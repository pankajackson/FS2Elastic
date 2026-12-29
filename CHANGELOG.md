# Changelog

## v0.2.0

### Added

- Added a Docker image and Docker Compose example. The dataset directory is mounted into the container, and the SQLite cache is kept in a persistent Docker volume.
- Added stdout logging so Docker can collect application logs. Rotating file logs are still written to the configured log path.
- Added `--delete-removed-records` to optionally remove Elasticsearch documents when rows are removed from a source file. Deletion requires a usable, unique row ID column and is disabled by default.
- Added `--reset-cache` to clear local sync state and re-index rows currently present in the source directory.
- Added per-file row ID column mappings using filename patterns relative to `dataset_source_dir`, with the global `dataset_record_id_column` setting as a fallback.
- Added SQLite-backed caching of file hashes and row-content hashes, including automatic import of the legacy JSON cache.
- Added incremental row syncing: only changed rows are uploaded, and unchanged documents keep their metadata.
- Added bounded process and thread concurrency for Elasticsearch bulk uploads, with retries for request failures and clearer reporting of document-level rejections.

### Changed

- File watching now uses polling and scans supported files at startup, improving detection on mounted and network filesystems.
- `fs2e_meta.created_at` is preserved across later updates; `fs2e_meta.modified_at` reflects the source file's modification time.
- Updated configuration and usage documentation for worker settings, row IDs, deletion, cache reset, and Docker deployment.

## v0.1.2

### Changed

- Corrected the Elasticsearch timestamp field name to use the `@timestamp` convention.
- Updated the project diagram and its README presentation.

## v0.1.1

### Fixed

- Adjusted Pydantic URL typing to remove warnings when validating Elasticsearch hosts.
- Corrected package metadata classifiers.

## v0.1.0

### Added

- Added configurable worker batching and multiprocessing for dataset uploads.
- Added multithreaded bulk processing and configurable chunk sizes.
- Added support for Excel (`.xls`, `.xlsx`) and JSON files alongside CSV.
- Added configurable Elasticsearch index prefixes and environment variable overrides.
- Added typed configuration models, improved logging, and startup file scanning/watch behavior.

## v0.0.1

### Added

- Initial release of the command-line file-to-Elasticsearch sync tool.
- Added TOML configuration, CSV indexing, Elasticsearch connection settings, and file watching.
- Added bulk indexing and basic dataset processing.
