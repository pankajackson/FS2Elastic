# FS2Elastic

Python based CLI for Syncing File System based Data (CSV file etc.) to Elasticsearch.

![alt text](https://github.com/pankajackson/FS2Elastic/blob/develop/docs/diagrams/FS2Elastic.png?raw=true)

## Features

- Real time csv file to Elasticsearch dataset syncing
- Configurable with custom config file

## Installation

```bash
pip install fs2elastic
```

## Configuration

On first run, FS2Elastic creates `~/.fs2elastic/fs2elastic.conf` with default settings and then continues starting the sync. Set `dataset_source_dir` and the Elasticsearch connection settings before relying on the sync. If Elasticsearch is unavailable or the defaults do not match your cluster, startup will fail; edit the generated config and run `fs2elastic` again.

- The configured directory is scanned at startup and watched for new or changed supported files.
- Environment variables named `FS2ES_` followed by the uppercase setting name override file values (for example, `FS2ES_ES_PASSWORD`).

### Default configuration

```toml
[AppConfig]
app_home = "/home/john/.fs2elastic"
app_config_file_path = "/home/john/.fs2elastic/fs2elastic.conf"

[DatasetConfig]
dataset_source_dir = "/home/john/csv_data_set"
dataset_supported_file_extensions = [ "csv", "xlsx", "xls", "json"]
dataset_record_id_column = ""
# Optional per-file ID columns; patterns match paths relative to dataset_source_dir.
# More specific matching patterns take precedence. Use "*" as a catch-all instead of dataset_record_id_column.
# dataset_record_id_columns = { "customers/*.csv" = "customer_id", "orders/*.csv" = "order_id" }
dataset_max_workers = 1
dataset_threads_per_worker = 10
dataset_chunk_size = 200

[ESConfig]
es_hosts = [ "https://localhost:9200",]
es_username = "elastic"
es_password = ""
es_timeout = 300
es_max_retries = 3
es_index_prefix = "fs2es-"
es_ssl_ca = ""
es_verify_certs = false

[LogConfig]
log_file_path = "/home/john/.fs2elastic/fs2elastic.log"
log_max_size = 10485760
log_backup_count = 5
```

### Dataset processing settings

- `dataset_chunk_size` is the number of rows in one Elasticsearch bulk upload.
- `dataset_record_id_column` optionally names a unique ID column used for every file unless a per-file mapping matches.
- `dataset_record_id_columns` optionally maps filename patterns to ID columns. Patterns match each file's path relative to `dataset_source_dir`; the most specific matching pattern wins, and `"*"` can be the catch-all. For example:

  ```toml
  [DatasetConfig.dataset_record_id_columns]
  "customers/*.csv" = "customer_id"
  "orders/*.csv" = "order_id"
  ```

  If no mapping matches, FS2Elastic uses `dataset_record_id_column` as the fallback. If all files use the same ID column, set the global column and leave the mapping empty. If you want mappings to cover every file, add `"*" = "id"` and leave the global column empty.
- `dataset_threads_per_worker` is the maximum number of chunks uploaded concurrently by each process.
- `dataset_max_workers` is the maximum number of processes running concurrently. Each process handles one process batch of up to `dataset_threads_per_worker` chunks; additional process batches wait for a process to become available.

For example, with 8,807 rows, chunk size 50, 5 threads per process, and 2 processes, FS2Elastic creates 177 chunks and groups them into 36 process batches. It runs at most 2 process batches at once, allowing up to 10 chunk uploads concurrently. The batches run in 18 waves: 17 full waves and one final wave with 2 batches.

When a watched file changes, FS2Elastic compares row-content hashes and uploads only rows whose content changed. Updated documents receive a new `@timestamp`; `fs2e_meta.modified_at` is the source file's modification time. Unchanged documents keep their stored metadata. If you leave `dataset_record_id_column` empty and no per-file mapping matches, row positions act as IDs, so inserting, deleting, or reordering rows can make other rows appear changed. Set a stable unique ID column to avoid that. Choose the ID strategy before the first sync: changing it later can create duplicate documents under the new IDs. Row deletion from Elasticsearch is disabled by default and can be enabled with `--delete-removed-records`.

The row cache is stored in `~/.fs2elastic/file_cache.sqlite3`. Existing `file_cache.json` data is imported automatically on first startup.

## Usage

### With the default config file

```bash
fs2elastic
```

### With a custom config file

```bash
fs2elastic -c <config file path>
eg: fs2elastic -c ~/Documents/fs2elastic_custom_config.conf
```

To also delete Elasticsearch documents when rows are removed from a watched file, start FS2Elastic with `--delete-removed-records`. Each file must resolve to a stable, unique ID column through `dataset_record_id_columns` or the fallback `dataset_record_id_column`. If there is no matching column, or its values are empty or duplicated, FS2Elastic logs a warning and skips deletion for that file while continuing normal sync. The option is off by default. Removing a dataset file itself does not delete its Elasticsearch index.

```bash
fs2elastic --delete-removed-records
```

To clear the local cache and re-index all rows currently present in the configured dataset directory, use `--reset-cache`:

```bash
fs2elastic --reset-cache
```

This clears only the local SQLite sync cache. FS2Elastic then treats current rows as needing indexing again; Elasticsearch documents for rows that are no longer in the files are not deleted. It cannot be combined with `--delete-removed-records`, because resetting removes the prior row IDs needed to identify those deletions.

#### Help

```bash
fs2elastic -h
```

#### Version

```bash
fs2elastic -v
```

### Use as a system service

The example below runs FS2Elastic as the dedicated `fs2elastic` user. Create the config and set its `app_home` and `log_file_path` to paths that user can write. Avoid putting persistent cache or log data under `/tmp`, which may be cleared at reboot.

```bash
# Install the package for the service user
sudo python3 -m pip install fs2elastic
```

```bash
# Create the service user's data directory
sudo install -d -o fs2elastic -g fs2elastic /var/lib/fs2elastic
sudo install -d -o fs2elastic -g fs2elastic /var/log/fs2elastic
sudo install -d -o root -g fs2elastic -m 0750 /etc/fs2elastic
```

```bash
# Create /etc/fs2elastic/fs2elastic.conf and set app_home and log_file_path
[AppConfig]
app_home = "/var/lib/fs2elastic"
app_config_file_path = "/etc/fs2elastic/fs2elastic.conf"

[DatasetConfig]
dataset_source_dir = "/home/john/csv_data_set"
dataset_supported_file_extensions = [ "csv", "xlsx", "xls", "json"]
dataset_record_id_column = ""
dataset_max_workers = 1
dataset_threads_per_worker = 10
dataset_chunk_size = 200

[ESConfig]
es_hosts = [ "https://localhost:9200",]
es_username = "elastic"
es_password = ""
es_timeout = 300
es_max_retries = 3
es_index_prefix = "fs2es-"
es_ssl_ca = ""
es_verify_certs = false

[LogConfig]
log_file_path = "/var/log/fs2elastic/fs2elastic.log"
log_max_size = 10485760
log_backup_count = 5

# replace with correct values
```

```bash
# Create the service file at /etc/systemd/system/fs2elastic.service:

[Unit]
Description=FS2Elastic Service
After=network.target

[Service]
User=fs2elastic
Group=fs2elastic
ExecStart=/usr/local/bin/fs2elastic -c /etc/fs2elastic/fs2elastic.conf
Restart=always

[Install]
WantedBy=multi-user.target
```

```bash
# Reloading Change to Systemd Unit Files
sudo systemctl daemon-reload
```

```bash
# Start service
sudo systemctl start fs2elastic
```

```bash
# Enable service to start on boot
sudo systemctl enable fs2elastic
```

```bash
# check status
sudo systemctl status fs2elastic
```

```bash
# Check logs (use the path configured by log_file_path)
sudo tail -f /var/log/fs2elastic/fs2elastic.log
```

```bash
# To stop service
sudo systemctl stop fs2elastic
```

```bash
# To remove service
sudo systemctl disable fs2elastic
sudo rm /etc/systemd/system/fs2elastic.service

```

## Uninstall

```bash
pip uninstall fs2elastic
```

## Who do I talk to?

- Repo owner or admin
- Other community or team contact
