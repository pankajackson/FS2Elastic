"""Persistent SQLite cache for synced files and their row-content hashes."""

import json
import logging
import os
import sqlite3
from typing import Any

from fs2elastic.typings import Config


def _file_cache_db_path(config: Config) -> str:
    os.makedirs(config.app_home, exist_ok=True)
    return os.path.join(config.app_home, "file_cache.sqlite3")


def initialize_file_cache(config: Config) -> None:
    """Create the SQLite cache and import the previous JSON cache once."""
    database_path = _file_cache_db_path(config)
    connection = sqlite3.connect(database_path, timeout=30)
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute(
            "CREATE TABLE IF NOT EXISTS cache_metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS file_state (
                file_path TEXT PRIMARY KEY,
                file_hash TEXT NOT NULL,
                row_cache_valid INTEGER NOT NULL DEFAULT 0,
                created_at TEXT
            )"""
        )
        columns = {
            row[1] for row in connection.execute("PRAGMA table_info(file_state)")
        }
        if "created_at" not in columns:
            connection.execute("ALTER TABLE file_state ADD COLUMN created_at TEXT")
        connection.execute(
            """CREATE TABLE IF NOT EXISTS row_hashes (
                file_path TEXT NOT NULL,
                record_id TEXT NOT NULL,
                row_hash TEXT NOT NULL,
                PRIMARY KEY (file_path, record_id)
            )"""
        )
        with connection:
            migrated = connection.execute(
                "SELECT value FROM cache_metadata WHERE key = 'legacy_json_imported'"
            ).fetchone()
            if migrated is None:
                legacy_path = os.path.join(config.app_home, "file_cache.json")
                try:
                    with open(legacy_path, "r", encoding="utf-8") as source:
                        legacy_cache = json.load(source)
                    if not isinstance(legacy_cache, dict):
                        legacy_cache = {}
                except FileNotFoundError:
                    legacy_cache = {}
                except (json.JSONDecodeError, OSError) as error:
                    logging.warning(
                        "Could not import legacy file cache %s: %s", legacy_path, error
                    )
                    legacy_cache = {}

                for file_path, entry in legacy_cache.items():
                    if isinstance(entry, str):
                        file_hash, row_hashes, row_cache_valid = entry, {}, False
                    elif isinstance(entry, dict) and isinstance(entry.get("file_hash"), str):
                        file_hash = entry["file_hash"]
                        row_hashes = entry.get("row_hashes", {})
                        row_cache_valid = (
                            "row_hashes" in entry and isinstance(row_hashes, dict)
                        )
                        if not isinstance(row_hashes, dict):
                            row_hashes = {}
                    else:
                        continue
                    connection.execute(
                        "INSERT OR REPLACE INTO file_state(file_path, file_hash, row_cache_valid) VALUES (?, ?, ?)",
                        (file_path, file_hash, int(row_cache_valid)),
                    )
                    connection.executemany(
                        "INSERT OR REPLACE INTO row_hashes(file_path, record_id, row_hash) VALUES (?, ?, ?)",
                        (
                            (file_path, str(record_id), str(row_hash))
                            for record_id, row_hash in row_hashes.items()
                        ),
                    )
                connection.execute(
                    "INSERT INTO cache_metadata(key, value) VALUES ('legacy_json_imported', '1')"
                )
    finally:
        connection.close()


def reset_file_cache(config: Config) -> None:
    """Forget all local sync state so the next scan upserts every current row."""
    initialize_file_cache(config)
    connection = sqlite3.connect(_file_cache_db_path(config), timeout=30)
    try:
        with connection:
            connection.execute("DELETE FROM row_hashes")
            connection.execute("DELETE FROM file_state")
    finally:
        connection.close()


def get_file_cache_entry(config: Config, file_path: str) -> dict[str, Any] | None:
    connection = sqlite3.connect(_file_cache_db_path(config), timeout=30)
    try:
        file_state = connection.execute(
            "SELECT file_hash, row_cache_valid, created_at FROM file_state WHERE file_path = ?",
            (file_path,),
        ).fetchone()
        if file_state is None:
            return None
        row_hashes = dict(
            connection.execute(
                "SELECT record_id, row_hash FROM row_hashes WHERE file_path = ?",
                (file_path,),
            ).fetchall()
        )
        return {
            "file_hash": file_state[0],
            "row_cache_valid": bool(file_state[1]),
            "created_at": file_state[2],
            "row_hashes": row_hashes,
        }
    finally:
        connection.close()


def update_file_cache_entry(
    config: Config,
    file_path: str,
    file_hash: str,
    row_hashes: dict[str, str],
    created_at: str | None = None,
) -> None:
    connection = sqlite3.connect(_file_cache_db_path(config), timeout=30)
    try:
        with connection:
            connection.execute(
                """INSERT INTO file_state(file_path, file_hash, row_cache_valid, created_at)
                   VALUES (?, ?, 1, ?)
                   ON CONFLICT(file_path) DO UPDATE SET
                       file_hash = excluded.file_hash,
                       row_cache_valid = 1,
                       created_at = COALESCE(file_state.created_at, excluded.created_at)""",
                (file_path, file_hash, created_at),
            )
            connection.executemany(
                """INSERT INTO row_hashes(file_path, record_id, row_hash)
                   VALUES (?, ?, ?)
                   ON CONFLICT(file_path, record_id) DO UPDATE SET row_hash = excluded.row_hash
                   WHERE row_hashes.row_hash != excluded.row_hash""",
                (
                    (file_path, str(record_id), row_hash)
                    for record_id, row_hash in row_hashes.items()
                ),
            )
            connection.execute(
                "CREATE TEMP TABLE current_record_ids (record_id TEXT PRIMARY KEY)"
            )
            connection.executemany(
                "INSERT INTO current_record_ids(record_id) VALUES (?)",
                ((str(record_id),) for record_id in row_hashes),
            )
            connection.execute(
                """DELETE FROM row_hashes
                   WHERE file_path = ?
                   AND record_id NOT IN (SELECT record_id FROM current_record_ids)""",
                (file_path,),
            )
    finally:
        connection.close()
