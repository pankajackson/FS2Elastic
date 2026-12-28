import hashlib
import fnmatch
import json
import logging
import multiprocessing
import numbers
import os
import re
from decimal import Decimal, InvalidOperation
from concurrent.futures import (
    FIRST_COMPLETED,
    ProcessPoolExecutor,
    ThreadPoolExecutor,
    as_completed,
    wait,
)
from datetime import datetime
from typing import Any, Generator

import pandas as pd
import pytz

from fs2elastic.es_handler import get_es_connection, put_es_bulk
from fs2elastic.typings import Config


def _record_to_action(record: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    return {
        "_index": meta["index"],
        "_id": record["record_id"],
        "_source": {
            "record": record,
            "fs2e_meta": meta,
            "@timestamp": datetime.now(tz=pytz.UTC),
        },
    }


def _hash_records(records: list[dict[str, Any]]) -> dict[str, str]:
    return {
        record["record_id"]: hashlib.sha256(
            json.dumps(
                {key: _normalize_hash_value(value) for key, value in record.items()},
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
                default=str,
            ).encode("utf-8")
        ).hexdigest()
        for record in records
    }


def _normalize_hash_value(value: Any) -> Any:
    # CSV inference can change an entire column from ints to strings when one
    # cell changes. Canonicalize scalar numbers so unchanged rows keep a stable hash.
    if isinstance(value, bool):
        return value
    if isinstance(value, numbers.Integral):
        return str(int(value))
    if isinstance(value, numbers.Real):
        try:
            return format(Decimal(str(value)).normalize(), "f")
        except InvalidOperation:
            return str(value)
    if isinstance(value, dict):
        return {str(key): _normalize_hash_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_normalize_hash_value(item) for item in value]
    if value is None:
        return ""
    return str(value)


def _process_chunk(
    config: Config,
    meta: dict[str, Any],
    chunk_type: str,
    records: list[Any],
    es_client,
) -> int:
    if chunk_type == "delete":
        actions = [
            {"_op_type": "delete", "_index": meta["index"], "_id": record_id}
            for record_id in records
        ]
        return put_es_bulk(
            config=config,
            actions=actions,
            es_client=es_client,
            ignore_missing_deletes=True,
        )
    actions = [_record_to_action(record, meta) for record in records]
    return put_es_bulk(config=config, actions=actions, es_client=es_client)


def _process_batch(
    config: Config,
    meta: dict[str, Any],
    chunks: list[tuple[str, list[Any]]],
    batch_id: int,
) -> int:
    """Process up to one chunk per thread in this process-level batch."""
    es_client = get_es_connection(config)
    try:
        with ThreadPoolExecutor(
            max_workers=config.dataset_threads_per_worker,
            thread_name_prefix=f"fs2elastic-batch-{batch_id}",
        ) as executor:
            futures = [
                executor.submit(_process_chunk, config, meta, chunk_type, chunk, es_client)
                for chunk_type, chunk in chunks
            ]
            return sum(future.result() for future in as_completed(futures))
    finally:
        es_client.close()


class DatasetProcessor:
    def __init__(
        self,
        source_file: str,
        config: Config,
        event_id: str,
        previous_row_hashes: dict[str, str] | None = None,
        delete_removed_records: bool = False,
        created_at: str | None = None,
    ) -> None:
        self.source_file = source_file
        self.config = config
        self.event_id = event_id
        self.previous_row_hashes = previous_row_hashes or {}
        self.delete_removed_records = delete_removed_records
        self.record_id_column = self._resolve_record_id_column()
        self.record_id_column_valid = False
        self.row_hashes: dict[str, str] = {}
        stable_created_at = (
            datetime.fromisoformat(created_at)
            if created_at
            else datetime.now(tz=pytz.UTC)
        )
        self.meta = {
            "created_at": stable_created_at,
            "modified_at": datetime.fromtimestamp(os.path.getmtime(source_file), tz=pytz.UTC),
            "source_path": source_file,
            "index": self._index_name(),
        }

    def _index_name(self) -> str:
        # Preserve the established per-file index name for existing deployments.
        suffix = re.sub(r"[^a-z0-9_-]", "", self.source_file.lower())
        prefix = re.sub(r"[^a-z0-9_-]", "", self.config.es_index_prefix.lower())
        name = f"{prefix}{suffix}".lstrip("-_")
        if len(name) > 255:
            digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:16]
            name = f"{name[:238]}-{digest}"
        return name

    def _resolve_record_id_column(self) -> str:
        relative_path = os.path.relpath(
            os.path.abspath(self.source_file),
            os.path.abspath(self.config.dataset_source_dir),
        ).replace(os.sep, "/")
        matches = [
            (pattern, column)
            for pattern, column in self.config.dataset_record_id_columns.items()
            if fnmatch.fnmatchcase(relative_path, pattern)
        ]
        if matches:
            # Prefer the pattern with the most literal characters; ties prefer
            # the longer pattern. This lets `*` serve as a clear catch-all.
            pattern, column = max(
                matches,
                key=lambda item: (
                    sum(char not in "*?[]" for char in item[0]),
                    len(item[0]),
                ),
            )
            if column.strip():
                return column.strip()
            logging.warning(
                "%s: ID column mapping for path pattern %r is empty; falling back to dataset_record_id_column",
                self.event_id,
                pattern,
            )
        return self.config.dataset_record_id_column.strip()

    def df(self) -> pd.DataFrame:
        match os.path.splitext(self.source_file)[-1].lower():
            case ".csv":
                df = pd.read_csv(self.source_file)
            case ".xlsx" | ".xls":
                df = pd.read_excel(self.source_file)
            case ".json":
                df = pd.read_json(self.source_file)
            case _:
                raise ValueError(f"Unsupported file type: {os.path.splitext(self.source_file)[-1]}")
        df.columns = df.columns.str.strip()
        df = df.fillna("")
        # pandas keeps IEEE infinity as a float, but Elasticsearch's JSON
        # parser rejects the non-standard Infinity/-Infinity tokens. Treat
        # these values like missing cells before hashing and indexing rows.
        df = df.replace([float("inf"), float("-inf")], "")
        id_column = self.record_id_column
        if id_column:
            if id_column not in df.columns:
                logging.warning(
                    "%s: Configured row ID column %r was not found; using row positions and skipping removed-row deletion for this file",
                    self.event_id,
                    id_column,
                )
                df["record_id"] = df.index.astype(str)
            else:
                ids = df[id_column].astype(str)
                if ids.str.strip().eq("").any() or ids.duplicated().any():
                    logging.warning(
                        "%s: Configured row ID column %r has empty or duplicate values; using row positions and skipping removed-row deletion for this file",
                        self.event_id,
                        id_column,
                    )
                    df["record_id"] = df.index.astype(str)
                else:
                    df["record_id"] = ids
                    self.record_id_column_valid = True
        else:
            if self.delete_removed_records:
                logging.warning(
                    "%s: No dataset_record_id_column or matching dataset_record_id_columns mapping is configured; removed-row deletion is skipped for this file",
                    self.event_id,
                )
            df["record_id"] = df.index.astype(str)
        return df

    def record_to_es_bulk_action(self, record: dict[str, Any]) -> dict[str, Any]:
        return _record_to_action(record, self.meta)

    def __generate_chunks(self, data_frame: pd.DataFrame) -> Generator[pd.DataFrame, Any, None]:
        for start in range(0, len(data_frame), self.config.dataset_chunk_size):
            yield data_frame.iloc[start : start + self.config.dataset_chunk_size]

    def process_chunk(self, chunk: pd.DataFrame, es_client=None) -> int:
        actions = [
            self.record_to_es_bulk_action(record)
            for record in chunk.to_dict(orient="records")
        ]
        return put_es_bulk(self.config, actions, es_client=es_client)

    def current_row_hashes(self) -> dict[str, str]:
        return _hash_records(self.df().to_dict(orient="records"))

    def process_batch(self, data_frame_batch: pd.DataFrame, batch_id: int) -> None:
        records = data_frame_batch.to_dict(orient="records")
        chunks = [
            ("index", records[start : start + self.config.dataset_chunk_size])
            for start in range(0, len(records), self.config.dataset_chunk_size)
        ]
        for offset in range(0, len(chunks), self.config.dataset_threads_per_worker):
            _process_batch(
                self.config,
                self.meta,
                chunks[offset : offset + self.config.dataset_threads_per_worker],
                batch_id,
            )

    def process_dataframe(self) -> dict[str, str]:
        data_frame = self.df()
        records = data_frame.to_dict(orient="records")
        self.row_hashes = _hash_records(records)
        changed_records = [
            record
            for record in records
            if self.previous_row_hashes.get(record["record_id"])
            != self.row_hashes[record["record_id"]]
        ]
        removed_record_ids = []
        if self.delete_removed_records and self.record_id_column_valid:
            removed_record_ids = sorted(
                set(self.previous_row_hashes) - set(self.row_hashes)
            )
        if data_frame.empty and not removed_record_ids:
            logging.info("%s: Dataset is empty; nothing to sync", self.event_id)
            return self.row_hashes

        if not changed_records and not removed_record_ids:
            logging.info("%s: File changed but no row content changed", self.event_id)
            return self.row_hashes

        work_chunks = [
            ("index", changed_records[start : start + self.config.dataset_chunk_size])
            for start in range(0, len(changed_records), self.config.dataset_chunk_size)
        ]
        work_chunks.extend(
            ("delete", removed_record_ids[start : start + self.config.dataset_chunk_size])
            for start in range(0, len(removed_record_ids), self.config.dataset_chunk_size)
        )
        process_batches = [
            work_chunks[start : start + self.config.dataset_threads_per_worker]
            for start in range(0, len(work_chunks), self.config.dataset_threads_per_worker)
        ]
        process_count = min(self.config.dataset_max_workers, len(process_batches))
        logging.info(
            "%s: Syncing %s changed row(s) and deleting %s removed row(s) out of %s as %s chunk(s) across %s process batch(es); up to %s process(es) and %s thread(s) per process (%s concurrent chunk(s))",
            self.event_id,
            len(changed_records),
            len(removed_record_ids),
            len(records),
            len(work_chunks),
            len(process_batches),
            process_count,
            self.config.dataset_threads_per_worker,
            process_count * self.config.dataset_threads_per_worker,
        )

        with ProcessPoolExecutor(
            max_workers=process_count,
            mp_context=multiprocessing.get_context("spawn"),
        ) as executor:
            next_batch_id = 0
            pending = {}
            while next_batch_id < min(process_count, len(process_batches)):
                pending[executor.submit(
                    _process_batch,
                    self.config,
                    self.meta,
                    process_batches[next_batch_id],
                    next_batch_id,
                )] = next_batch_id
                next_batch_id += 1

            try:
                while pending:
                    completed, _ = wait(pending, return_when=FIRST_COMPLETED)
                    for future in completed:
                        batch_id = pending.pop(future)
                        try:
                            retry_count = future.result()
                            if retry_count:
                                logging.warning(
                                    "%s: Process batch %s completed with %s bulk retry(s)",
                                    self.event_id,
                                    batch_id,
                                    retry_count,
                                )
                        except Exception as error:
                            for queued in pending:
                                queued.cancel()
                            raise RuntimeError(
                                f"{self.event_id}: Process batch {batch_id} failed"
                            ) from error

                        if next_batch_id < len(process_batches):
                            pending[executor.submit(
                                _process_batch,
                                self.config,
                                self.meta,
                                process_batches[next_batch_id],
                                next_batch_id,
                            )] = next_batch_id
                            next_batch_id += 1
            except KeyboardInterrupt:
                for future in pending:
                    future.cancel()
                raise
        return self.row_hashes

    def es_sync(self) -> dict[str, str]:
        return self.process_dataframe()
