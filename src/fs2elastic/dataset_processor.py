import hashlib
import logging
import math
import multiprocessing
import os
import re
import time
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
    records: list[dict[str, Any]],
    batch_id: int,
) -> int:
    """Process one process-level batch, parallelizing its ES bulk chunks by thread."""
    es_client = get_es_connection(config)
    try:
        with ThreadPoolExecutor(
            max_workers=config.dataset_threads_per_worker,
            thread_name_prefix=f"fs2elastic-batch-{batch_id}",
        ) as executor:
            chunks = (
                records[start : start + config.dataset_chunk_size]
                for start in range(0, len(records), config.dataset_chunk_size)
            )
            pending = set()
            for _ in range(config.dataset_threads_per_worker):
                chunk = next(chunks, None)
                if chunk is None:
                    break
                pending.add(executor.submit(_process_chunk, config, meta, chunk, es_client))

            retry_count = 0
            while pending:
                completed, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in completed:
                    retry_count += future.result()
                    chunk = next(chunks, None)
                    if chunk is not None:
                        pending.add(executor.submit(_process_chunk, config, meta, chunk, es_client))
            return retry_count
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
        _process_batch(self.config, self.meta, records, batch_id)

    def process_dataframe(self) -> None:
        data_frame = self.df()
        if data_frame.empty:
            logging.info("%s: Dataset is empty; nothing to sync", self.event_id)
            return

        records = data_frame.to_dict(orient="records")
        chunk_count = math.ceil(len(records) / self.config.dataset_chunk_size)
        batch_count = min(self.config.dataset_max_workers, chunk_count)
        logging.info(
            "%s: Syncing %s records in %s process batch(es), up to %s thread(s) per batch",
            self.event_id,
            len(records),
            batch_count,
            self.config.dataset_threads_per_worker,
        )

        base_batch_size, remainder = divmod(len(records), batch_count)
        batches = []
        start = 0
        for batch_id in range(batch_count):
            batch_size = base_batch_size + (1 if batch_id < remainder else 0)
            batches.append(records[start : start + batch_size])
            start += batch_size

        with ProcessPoolExecutor(
            max_workers=batch_count,
            mp_context=multiprocessing.get_context("spawn"),
        ) as executor:
            futures = {
                executor.submit(_process_batch, self.config, self.meta, batch, batch_id): batch_id
                for batch_id, batch in enumerate(batches)
            }
            try:
                for future in as_completed(futures):
                    batch_id = futures[future]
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
                        for pending in futures:
                            pending.cancel()
                        raise RuntimeError(
                            f"{self.event_id}: Process batch {batch_id} failed"
                        ) from error
            except KeyboardInterrupt:
                for future in futures:
                    future.cancel()
                raise

    def es_sync(self) -> None:
        self.process_dataframe()
