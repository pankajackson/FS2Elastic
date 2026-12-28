import hashlib
import logging
import multiprocessing
import os
import re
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


def _process_chunk(
    config: Config,
    meta: dict[str, Any],
    records: list[dict[str, Any]],
    es_client,
) -> int:
    actions = [_record_to_action(record, meta) for record in records]
    return put_es_bulk(config=config, actions=actions, es_client=es_client)


def _process_batch(
    config: Config,
    meta: dict[str, Any],
    chunks: list[list[dict[str, Any]]],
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
                executor.submit(_process_chunk, config, meta, chunk, es_client)
                for chunk in chunks
            ]
            return sum(future.result() for future in as_completed(futures))
    finally:
        es_client.close()


class DatasetProcessor:
    def __init__(self, source_file: str, config: Config, event_id: str) -> None:
        self.source_file = source_file
        self.config = config
        self.event_id = event_id
        self.meta = {
            "created_at": datetime.fromtimestamp(os.path.getctime(source_file), tz=pytz.UTC),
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

    def process_batch(self, data_frame_batch: pd.DataFrame, batch_id: int) -> None:
        records = data_frame_batch.to_dict(orient="records")
        chunks = [
            records[start : start + self.config.dataset_chunk_size]
            for start in range(0, len(records), self.config.dataset_chunk_size)
        ]
        for offset in range(0, len(chunks), self.config.dataset_threads_per_worker):
            _process_batch(
                self.config,
                self.meta,
                chunks[offset : offset + self.config.dataset_threads_per_worker],
                batch_id,
            )

    def process_dataframe(self) -> None:
        data_frame = self.df()
        if data_frame.empty:
            logging.info("%s: Dataset is empty; nothing to sync", self.event_id)
            return

        records = data_frame.to_dict(orient="records")
        chunks = [
            records[start : start + self.config.dataset_chunk_size]
            for start in range(0, len(records), self.config.dataset_chunk_size)
        ]
        process_batches = [
            chunks[start : start + self.config.dataset_threads_per_worker]
            for start in range(0, len(chunks), self.config.dataset_threads_per_worker)
        ]
        process_count = min(self.config.dataset_max_workers, len(process_batches))
        logging.info(
            "%s: Syncing %s records as %s chunk(s) across %s process batch(es); up to %s process(es) and %s thread(s) per process (%s concurrent chunk(s))",
            self.event_id,
            len(records),
            len(chunks),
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

    def es_sync(self) -> None:
        self.process_dataframe()
