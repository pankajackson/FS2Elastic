import os
import re
import hashlib
import pandas as pd
from typing import Any, Generator
import logging
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
import pytz
from fs2elastic.es_handler import put_es_bulk
from fs2elastic.typings import Config


class DatasetProcessor:
    def __init__(self, source_file: str, config: Config, event_id: str) -> None:
        """
        The function initializes an object with source file information, configuration settings, and event
        ID, along with metadata including creation and modification timestamps and index details.

        :param source_file: The `source_file` parameter in the `__init__` method is a string that represents
        the path to a source file. It is used to initialize the `source_file` attribute of the class
        instance
        :type source_file: str
        :param config: The `config` parameter in the `__init__` method is of type `Config`. It is used to
        store configuration settings or options that can be accessed and used within the class. This could
        include settings related to the behavior of the class, default values, or any other configuration
        data needed for
        :type config: Config
        :param event_id: The `event_id` parameter in the `__init__` method is a string that represents the
        unique identifier for an event. It is one of the parameters required for initializing an instance of
        the class that this method belongs to
        :type event_id: str
        """
        self.source_file = source_file
        self.config = config
        self.event_id = event_id
        self.meta = {
            "created_at": datetime.fromtimestamp(
                os.path.getctime(source_file), tz=pytz.UTC
            ),
            "modified_at": datetime.fromtimestamp(
                os.path.getmtime(source_file), tz=pytz.UTC
            ),
            "source_path": source_file,
            "index": self._index_name(),
        }

    def _index_name(self) -> str:
        # Preserve the established per-file index name for existing deployments.
        # Sanitize unusual Unicode/path characters and cap the name length.
        suffix = re.sub(r"[^a-z0-9_-]", "", self.source_file.lower())
        prefix = re.sub(r"[^a-z0-9_-]", "", self.config.es_index_prefix.lower())
        name = f"{prefix}{suffix}".lstrip("-_")
        if len(name) > 255:
            digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:16]
            name = f"{name[:238]}-{digest}"
        return name

    def df(self) -> pd.DataFrame:
        """
        This function reads a file into a pandas DataFrame based on its file extension and performs some
        data cleaning operations.
        """
        match os.path.splitext(self.source_file)[-1].lower():
            case ".csv":
                df = pd.read_csv(self.source_file)
            case ".xlsx" | ".xls":
                df = pd.read_excel(self.source_file)
            case ".json":
                df = pd.read_json(self.source_file)
            case _:
                logging.error(
                    f"{self.event_id}: {os.path.splitext(self.source_file)[-1]} filetype not supported"
                )
                return pd.DataFrame()
        df.columns = df.columns.str.strip()
        df = df.fillna("")
        df["record_id"] = df.index.astype(str)
        return df

    def record_to_es_bulk_action(self, record: dict[str, Any]) -> dict[str, Any]:
        """
        The function `record_to_es_bulk_action` creates a dictionary for bulk indexing a record in
        Elasticsearch.

        :param record: The `record` parameter is a dictionary containing information about a record. It is
        expected to have a key "record_id" which will be used as the "_id" in the Elasticsearch bulk action.
        The function `record_to_es_bulk_action` creates a dictionary in the format required for bulk
        indexing in
        :type record: dict[str, Any]
        :return: A dictionary is being returned with the following keys and values:
        - "_index": the value of self.meta["index"]
        - "_id": the value of record["record_id"]
        - "_source": a dictionary containing the following key-value pairs:
            - "record": the input record dictionary
            - "fs2e_meta": the value of self.meta
            - "timestamp": the current
        """
        return {
            "_index": self.meta["index"],
            "_id": record["record_id"],
            "_source": {
                "record": record,
                "fs2e_meta": self.meta,
                "@timestamp": datetime.now(tz=pytz.UTC),
            },
        }

    def __generate_batches(
        self, max_batch_count: int
    ) -> Generator[pd.DataFrame, Any, None]:
        """
        This function generates batches of data from a DataFrame based on specified parameters.

        :param max_batch_count: The `max_batch_count` parameter specifies the maximum number of batches that
        should be generated during the batching process. This parameter is used to limit the number of
        batches generated based on a certain criteria or constraint
        :type max_batch_count: int
        """
        # max_batch_count is retained for compatibility; chunk size bounds memory
        # sent to Elasticsearch and the dataframe is loaded only once by the caller.
        data_frame = self._data_frame
        for start in range(0, len(data_frame), self.config.dataset_chunk_size):
            yield data_frame.iloc[start : start + self.config.dataset_chunk_size]

    def __generate_chunks(
        self, data_frame: pd.DataFrame
    ) -> Generator[pd.DataFrame, Any, None]:
        """
        This function generates chunks of a pandas DataFrame based on a specified chunk size.

        :param data_frame: The `data_frame` parameter is a Pandas DataFrame that contains the data to be
        processed in chunks. The function `__generate_chunks` generates chunks of the DataFrame based on the
        specified chunk size from the configuration (`self.config.dataset_chunk_size`). It yields these
        chunks one by one using a generator
        :type data_frame: pd.DataFrame
        """
        for i in range(0, data_frame.shape[0], self.config.dataset_chunk_size):
            yield data_frame.iloc[i : i + self.config.dataset_chunk_size]

    def process_chunk(self, chunk: pd.DataFrame) -> None:
        """
        The function processes a chunk of data by converting it to Elasticsearch bulk actions and pushing it
        to Elasticsearch, with error handling.

        :param chunk: The `chunk` parameter in the `process_chunk` method is expected to be a pandas
        DataFrame containing the data that needs to be processed. This method processes the chunk of data by
        converting it into a dictionary format and then pushing it to Elasticsearch in bulk using the
        `put_es_bulk` function. If
        :type chunk: pd.DataFrame
        """
        put_es_bulk(
            config=self.config,
            actions=map(self.record_to_es_bulk_action, chunk.to_dict(orient="records")),
        )

    def process_batch(self, data_frame_batch: pd.DataFrame, batch_id: int) -> None:
        """
        The `process_batch` function processes a batch of data frames in parallel using ThreadPoolExecutor.

        :param data_frame_batch: The `data_frame_batch` parameter is a Pandas DataFrame that contains the
        data to be processed in batches
        :type data_frame_batch: pd.DataFrame
        :param batch_id: The `batch_id` parameter in the `process_batch` method is an integer that
        represents the identifier of the current batch being processed. It is used to uniquely identify the
        batch and can be helpful for tracking and logging purposes during batch processing
        :type batch_id: int
        """
        for chunk_id, chunk in enumerate(self.__generate_chunks(data_frame_batch), 1):
            self.process_chunk(chunk)

    def process_dataframe(self):
        """
        The `process_dataframe` function uses a `ProcessPoolExecutor` to process batches of data in
        parallel.
        """
        self._data_frame = self.df()
        if self._data_frame.empty:
            logging.info(f"{self.event_id}: Dataset is empty; nothing to sync")
            return
        logging.info(f"{self.event_id}: Syncing {len(self._data_frame)} records")
        max_workers = self.config.dataset_max_workers * self.config.dataset_threads_per_worker
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [
                executor.submit(self.process_chunk, chunk)
                for chunk in self.__generate_chunks(self._data_frame)
            ]
            # Calling result surfaces bulk failures so the watcher does not mark
            # a partially synced file as complete.
            for future in futures:
                future.result()

    def es_sync(self):
        """
        The `es_sync` function in Python likely processes a dataframe.
        """
        self.process_dataframe()
