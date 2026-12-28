import os
import pathlib
import hashlib
import threading
import time
import json
import uuid
import logging
import datetime
from logging.handlers import RotatingFileHandler
from watchdog.observers.polling import PollingObserver
from watchdog.events import FileSystemEventHandler, FileSystemEvent, FileCreatedEvent
import argparse
from importlib.metadata import version as pkg_version
from fs2elastic.confbuilder import get_config
from fs2elastic.dataset_processor import DatasetProcessor
from fs2elastic.es_handler import get_es_connection
from fs2elastic.typings import Config

_observer: PollingObserver | None = None


def get_version() -> str:
    """
    The function `get_version()` returns the version of the package "fs2elastic".
    :return: The `get_version` function is returning the version of the package "fs2elastic" using
    `pkg_resources.get_distribution("fs2elastic").version`.
    """
    try:
        return pkg_version("fs2elastic")
    except Exception:
        return "unknown"


# Configure logging
def init_logger(log_file_path: str, log_max_size: int, log_backup_count: int):
    """
    The `init_logger` function sets up a logger in Python that writes log messages to a file with
    rotation based on size and count.
    
    :param log_file_path: The `log_file_path` parameter is the file path where the log messages will be
    written to. It should be a string representing the path to the log file
    :type log_file_path: str
    :param log_max_size: The `log_max_size` parameter specifies the maximum size in bytes that the log
    file can reach before it is rotated. This parameter is used in conjunction with the
    `RotatingFileHandler` to control the size of the log files. When the log file reaches this size, it
    will be rotated and
    :type log_max_size: int
    :param log_backup_count: The `log_backup_count` parameter specifies the number of backup log files
    to keep when rotating log files. When the log file reaches the specified size (`log_max_size`), it
    will be rotated, and the oldest log file will be removed if the number of backup log files exceeds
    the `log_backup
    :type log_backup_count: int
    """
    os.makedirs(os.path.dirname(os.path.abspath(log_file_path)), exist_ok=True)
    logger = logging.getLogger("")
    logger.setLevel(logging.INFO)
    for handler in logger.handlers:
        if isinstance(handler, RotatingFileHandler) and handler.baseFilename == os.path.abspath(log_file_path):
            return
    file_handler = RotatingFileHandler(
        log_file_path, maxBytes=log_max_size, backupCount=log_backup_count
    )
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s]: %(message)s")
    )
    # Add rotating file handler to the root logger
    logger.addHandler(file_handler)


def is_file_extensions_supported(
    path: str, source_dir: str, supported_file_extensions: list[str]
) -> bool:
    """
    The function `is_file_extensions_supported` checks if a file matches any of the supported file
    extensions.

    :param path: The `path` parameter represents the file path that you want to check for supported file
    extensions
    :type path: str
    :param source_dir: Source_dir is the directory path where the files are located. It is used as a
    reference point to determine the relative path of the file being checked for supported extensions
    :type source_dir: str
    :param supported_file_extensions: Supported file extensions are the list of file extensions that
    your function will check against when determining if a file matches any of them. For example, if you
    want to check if a file has extensions like 'txt', 'csv', or 'pdf', you would provide those
    extensions in the `supported_file_extensions
    :type supported_file_extensions: list[str]
    :return: a boolean value - True if the file matches any of the supported extensions, and False if it
    does not match any of the supported extensions.
    """
    """Check if the file matches any supported extensions."""
    try:
        candidate = pathlib.Path(path).resolve()
        root = pathlib.Path(source_dir).resolve()
        candidate.relative_to(root)
    except (ValueError, OSError):
        return False
    if not candidate.is_file():
        return False
    suffix = candidate.suffix.lower().lstrip(".")
    for extension in supported_file_extensions:
        if suffix == extension.lower().lstrip("."):
            return True
    return False


def process_event(
    config: Config,
    event: FileSystemEvent,
    previous_row_hashes: dict[str, str] | None = None,
) -> dict[str, str] | None:
    """
    The function `process_event` processes a file system event by syncing data to Elasticsearch and
    logging the process.

    :param config: The `config` parameter in the `process_event` function is of type `Config`. It is
    used to pass configuration settings or options to the function for processing the event. The
    specific structure and content of the `Config` class would depend on how it is defined in your
    codebase. It likely
    :type config: Config
    :param event: The `event` parameter in the `process_event` function is of type `FileSystemEvent`. It
    seems like this function processes a file system event, likely related to syncing data from a source
    file to Elasticsearch. The function generates a unique event ID using `uuid.uuid4().hex`, creates a
    `
    :type event: FileSystemEvent
    :return: The row hashes after a successful sync, or `None` when processing fails.
    """
    event_id = uuid.uuid4().hex
    try:
        ds_processor = DatasetProcessor(
            source_file=event.src_path,
            config=config,
            event_id=event_id,
            previous_row_hashes=previous_row_hashes,
        )
        logging.info(f"SYNC_STARTED: {event_id} {event.src_path}.")
        start_time = datetime.datetime.now()
        row_hashes = ds_processor.es_sync()
        end_time = datetime.datetime.now()
        total_time = end_time - start_time
        logging.info(
            f"SYNC_FINISHED: {event_id} [duration: {total_time}] {event.src_path}."
        )
        return row_hashes
    except Exception as e:
        logging.exception(f"SYNC_FAILED: {event_id} {event.src_path}: {e}")
        return None


def get_or_update_file_cache(
    config: Config,
    event: FileSystemEvent | None = None,
    file_hash: str | None = None,
    row_hashes: dict[str, str] | None = None,
):
    """
    The function `get_or_update_file_cache` creates or updates a file cache stored in a JSON file based
    on a given event.

    :param config: The `config` parameter is an object that contains configuration settings for the
    application. It likely includes information such as the application's home directory and other
    settings needed for the application to run
    :type config: Config
    :param event: The `event` parameter in the `get_or_update_file_cache` function is of type
    `FileSystemEvent | None`. This means it can either be a `FileSystemEvent` object or `None`. The
    function uses this parameter to update the file cache with the hash of the file referenced by the
    event
    :type event: FileSystemEvent | None
    :return: The function `get_or_update_file_cache` returns the file cache dictionary after updating it
    with the hash of the file if an event is provided.
    """
    file_cache_path = os.path.join(config.app_home, "file_cache.json")
    os.makedirs(config.app_home, exist_ok=True)
    try:
        with open(file_cache_path, "r", encoding="utf-8") as f:
            file_cache = json.load(f)
        if not isinstance(file_cache, dict):
            file_cache = {}
    except FileNotFoundError:
        file_cache = {}
    except (json.JSONDecodeError, OSError) as error:
        logging.warning(f"Could not read file cache {file_cache_path}: {error}")
        file_cache = {}
    if event:
        if file_hash is None:
            with open(event.src_path, "rb") as source:
                file_hash = hashlib.sha256(source.read()).hexdigest()
        file_cache[event.src_path] = {
            "file_hash": file_hash,
            "row_hashes": row_hashes or {},
        }
        temporary_path = f"{file_cache_path}.tmp"
        with open(temporary_path, "w", encoding="utf-8") as f:
            json.dump(file_cache, f, separators=(",", ":"))
        os.replace(temporary_path, file_cache_path)
    return file_cache


# The `FSHandler` class is a subclass of `FileSystemEventHandler` that processes file system events
# for supported file extensions and updates a file cache accordingly.
class FSHandler(FileSystemEventHandler):

    def __init__(self, config: Config):
        """
        The function initializes an object with a configuration and file cache.

        :param config: The `config` parameter is an instance of the `Config` class. It is being passed to
        the `__init__` method of a class as an argument. The `Config` class likely contains configuration
        settings or parameters that are needed for the functionality of the class
        :type config: Config
        """
        self.file_cache = get_or_update_file_cache(config=config)
        self.config = config
        self.cache_lock = threading.Lock()
        super().__init__()

    def process_event(self, event: FileSystemEvent) -> None:
        """
        The `process_event` function processes a FileSystemEvent by checking if it is a directory, verifying
        if the file extension is supported, calculating the file hash, and updating the file cache based on
        the event.

        :param event: The `event` parameter in the `process_event` method is of type `FileSystemEvent`,
        which likely represents an event related to changes in the file system, such as file creation,
        modification, or deletion
        :type event: FileSystemEvent
        :return: The `process_event` method returns `None`.
        """
        if event.is_directory:
            return
        if is_file_extensions_supported(
            path=event.src_path,
            source_dir=self.config.dataset_source_dir,
            supported_file_extensions=self.config.dataset_supported_file_extensions,
        ):
            try:
                with open(event.src_path, "rb") as source:
                    file_hash = hashlib.sha256(source.read()).hexdigest()
                with self.cache_lock:
                    entry = self.file_cache.get(event.src_path)
                    if isinstance(entry, dict):
                        cached_file_hash = entry.get("file_hash")
                        previous_row_hashes = entry.get("row_hashes", {})
                        row_cache_valid = isinstance(previous_row_hashes, dict)
                    else:
                        # Older cache versions stored only a whole-file hash.
                        # Row-level hashes are initialized below when needed.
                        cached_file_hash = entry
                        previous_row_hashes = {}
                        row_cache_valid = False
                    if not isinstance(previous_row_hashes, dict):
                        previous_row_hashes = {}
                    if (
                        row_cache_valid
                        and cached_file_hash == file_hash
                    ):
                        logging.info(f"Skipping unchanged file {event.src_path}")
                        return
                    if isinstance(entry, str) and cached_file_hash == file_hash:
                        # Upgrade the legacy whole-file cache without re-uploading
                        # content already synced by the previous cache version.
                        processor = DatasetProcessor(
                            source_file=event.src_path,
                            config=self.config,
                            event_id=uuid.uuid4().hex,
                        )
                        row_hashes = processor.current_row_hashes()
                        self.file_cache = get_or_update_file_cache(
                            config=self.config,
                            event=event,
                            file_hash=file_hash,
                            row_hashes=row_hashes,
                        )
                        logging.info(f"Initialized row cache for {event.src_path}")
                        return
                    row_hashes = process_event(
                        config=self.config,
                        event=event,
                        previous_row_hashes=previous_row_hashes,
                    )
                    if row_hashes is not None:
                        self.file_cache = get_or_update_file_cache(
                            config=self.config,
                            event=event,
                            file_hash=file_hash,
                            row_hashes=row_hashes,
                        )
            except FileNotFoundError:
                # Editors often emit an event after replacing or removing a file.
                logging.info(f"File disappeared before it could be synced: {event.src_path}")

    def on_created(self, event: FileSystemEvent) -> None:
        """
        This function is a method that is triggered when a file creation event occurs,
        and it processes the event.

        :param event: The `event` parameter in the `on_created` method is of type `FileSystemEvent`, which
        is used to represent an event related to changes in the file system, such as file creation,
        modification, or deletion
        :type event: FileSystemEvent
        """
        self.process_event(event=event)

    def on_modified(self, event: FileSystemEvent) -> None:
        """
        The `on_modified` function processes a file system event when a file is modified.

        :param event: The `event` parameter in the `on_modified` method is of type `FileSystemEvent`. It is
        used to represent an event that occurs in the file system, such as a file being modified
        :type event: FileSystemEvent
        """
        self.process_event(event=event)

    def on_moved(self, event) -> None:
        """Editors commonly save by moving a completed temporary file into place."""
        if event.is_directory:
            return
        self.process_event(event=FileCreatedEvent(event.dest_path))


def start_sync(config: Config) -> None:
    """
    The function `start_sync` sets up a file system event handler to monitor a directory for changes and
    runs indefinitely until interrupted by a keyboard interrupt.

    :param config: The `config` parameter is an object of type `Config`, which is likely a custom class
    or data structure containing configuration settings for the synchronization process. It may include
    attributes such as `dataset_source_dir` which is the path to the directory that needs to be
    monitored for changes
    :type config: Config
    """
    global _observer
    event_handler = FSHandler(config)
    # Polling works on network and mounted filesystems that do not reliably
    # forward native inotify/FSEvents notifications (common with NAS mounts).
    observer = PollingObserver(timeout=1)
    _observer = observer
    observer.schedule(event_handler, path=config.dataset_source_dir, recursive=True)
    observer.start()

    try:
        # Watchdog only reports changes after it starts; process existing files at startup.
        for root, _, filenames in os.walk(config.dataset_source_dir):
            for filename in filenames:
                path = os.path.join(root, filename)
                if is_file_extensions_supported(
                    path,
                    config.dataset_source_dir,
                    config.dataset_supported_file_extensions,
                ):
                    event_handler.process_event(FileCreatedEvent(path))
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        observer.stop()
        observer.join()
        _observer = None


def stop_sync():
    """
    The function `stop_sync` creates an observer object, stops it, and then waits for it to finish.
    """
    if _observer is not None:
        _observer.stop()
        _observer.join()


def main():
    """
    The `main` function in this Python script parses command line arguments, retrieves configuration
    settings, initializes logging, establishes connection to Elasticsearch, and starts the
    synchronization process.
    """
    parser = argparse.ArgumentParser(
        prog="fs2elastic",
        epilog="Please report bugs at pankajackson@live.co.uk",
        description="Sync local directory datasets to Elasticsearch in daemon mode.",
    )
    parser.add_argument(
        "-c",
        "--config",
        required=False,
        type=str,
        help=f"Config file path. default: ~/.fs2elastic/fs2elastic.conf",
        metavar="<path>",
    )
    parser.add_argument(
        "-v", "--version", required=False, action="store_true", help="Show version"
    )

    args = parser.parse_args()
    if args.version:
        print(f"fs2elastic: {get_version()}")
        return
    else:
        config = get_config(args.config) if args.config else get_config()
        try:
            init_logger(
                log_file_path=config.log_file_path,
                log_max_size=config.log_max_size,
                log_backup_count=config.log_backup_count,
            )

            es_client = get_es_connection(config)
            try:
                logging.info(es_client.info())
            finally:
                es_client.close()
            start_sync(config)
        except Exception as e:
            logging.error(f"Error connecting to the remote host: {e}")
            raise SystemExit(1) from e


if __name__ == "__main__":
    main()
