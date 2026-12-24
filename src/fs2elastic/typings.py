import os
from typing import Annotated
from pathlib import Path
from pydantic import BaseModel, Field, HttpUrl, AfterValidator


# The line `HttpUrlString = Annotated[HttpUrl, AfterValidator(str)]` is defining a type alias
# `HttpUrlString` using Python's `Annotated` feature from the `typing` module. It is specifying that
# `HttpUrlString` is a string that should be validated as an HTTP URL using the `HttpUrl` type from
# the `pydantic` library. Additionally, it is applying a custom validator `AfterValidator(str)` which
# ensures that the string is a valid HTTP URL after converting it to a string.
HttpUrlString = Annotated[HttpUrl, AfterValidator(str)]

# define variable `fs2elastic_home` that represents the home directory path for a application
fs2elastic_home = Path.home() / ".fs2elastic"


# The AppConfig class defines attributes for the home directory and configuration file path of an
# application.
class AppConfig(BaseModel):
    app_home: Path = fs2elastic_home
    app_config_file_path: Path = fs2elastic_home / "fs2elastic.conf"


# This Python class `DatasetConfig` defines configuration parameters for dataset processing.
class DatasetConfig(BaseModel):
    dataset_source_dir: Path = Path.home()
    dataset_supported_file_extensions: list[str] = ["csv", "xlsx", "xls", "json"]
    dataset_max_workers: int = Field(default=1, gt=0)
    dataset_threads_per_worker: int = Field(default=10, gt=0)
    dataset_chunk_size: int = Field(default=200, gt=0)


# This Python class defines configuration settings for connecting to an Elasticsearch cluster.
class ESConfig(BaseModel):
    es_hosts: list[HttpUrlString] = ["http://localhost:9200"]
    es_username: str = "elastic"
    es_password: str = ""
    es_timeout: int = Field(default=300, gt=0)
    es_index_prefix: str = "fs2elastic-"
    es_ssl_ca: Path | None = None
    es_verify_certs: bool = False


# The class `LogConfig` defines attributes for configuring logging settings such as log file path,
# maximum size, and backup count.
class LogConfig(BaseModel):
    log_file_path: Path = fs2elastic_home / "fs2elastic.log"
    log_max_size: int = Field(default=10 * 1024 * 1024, gt=0)  # 10MB
    log_backup_count: int = Field(default=5, ge=0)


# The class `Config` inherits from `AppConfig`, `DatasetConfig`, `ESConfig`, and `LogConfig` to create a consolidated config class, with the
# additional configuration setting `extra = "forbid"`.
class Config(AppConfig, DatasetConfig, ESConfig, LogConfig):
    class Config:
        extra = "forbid"
