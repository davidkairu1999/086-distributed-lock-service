"""Bounded short SQLite transactions, separate process ownership per database."""

import fcntl
import os
import sqlite3
import stat
import threading
from contextlib import contextmanager

from .authority import Authority, safe_path
from .models import FenceError

APP_ID = 100086


class Database:
    def __init__(self, workspace, role, schema, tables, *, create=False):
        self.authority = Authority(workspace)
        self.role = role
        self.path = safe_path(self.authority.workspace / f"{role}.sqlite3", exists=not create)
        self._mutex = threading.RLock()
        self._fd = None
        self.connection = None
        lock = safe_path(self.path.with_suffix(".lock"), exists=False)
        try:
            self._fd = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
            info = os.fstat(self._fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise FenceError("unsafe_path", 422)
            fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if create:
                descriptor = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                os.close(descriptor)
            self._guard()
            self.connection = sqlite3.connect(
                self.path, timeout=0.25, isolation_level=None, check_same_thread=False
            )
            self.connection.row_factory = sqlite3.Row
            self.connection.execute("PRAGMA trusted_schema=OFF")
            self.connection.execute("PRAGMA foreign_keys=ON")
            self.connection.execute("PRAGMA synchronous=FULL")
            self.connection.execute("PRAGMA max_page_count=2048")
            if create:
                self.connection.execute("PRAGMA journal_mode=DELETE")
                self.connection.executescript("BEGIN IMMEDIATE; " + schema)
                self.connection.execute(
                    "INSERT INTO metadata VALUES (?,?,?)",
                    (role, self.authority.authority_id, self.authority.key_hash),
                )
                self.connection.execute(f"PRAGMA application_id={APP_ID}")
                self.connection.execute("PRAGMA user_version=1")
                self.connection.commit()
            self._check_schema(tables)
            with self.transaction() as connection:
                self._validate_rows(connection)
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
            self.close()
            if isinstance(error, FenceError):
                raise
            raise FenceError("storage_invalid", 503) from error

    def _guard(self):
        for suffix in ("", "-journal", "-wal", "-shm"):
            safe_path(str(self.path) + suffix, exists=not suffix)

    def _check_schema(self, tables):
        connection = self.connection
        objects = list(connection.execute("SELECT type,name FROM sqlite_master"))
        actual_tables = {row["name"] for row in objects if row["type"] == "table"}
        if (
            actual_tables != tables
            or any(
                row["type"] not in ("table", "index")
                or (row["type"] == "index" and not row["name"].startswith("sqlite_autoindex_"))
                for row in objects
            )
            or connection.execute("PRAGMA application_id").fetchone()[0] != APP_ID
            or connection.execute("PRAGMA user_version").fetchone()[0] != 1
            or connection.execute("PRAGMA journal_mode").fetchone()[0] != "delete"
            or connection.execute("PRAGMA quick_check").fetchone()[0] != "ok"
            or [tuple(row) for row in connection.execute("SELECT * FROM metadata")]
            != [(self.role, self.authority.authority_id, self.authority.key_hash)]
        ):
            raise FenceError("storage_invalid", 503)

    @contextmanager
    def transaction(self, write=False):
        with self._mutex:
            if self.connection is None:
                raise FenceError("storage_closed", 503)
            try:
                self._guard()
                self.connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield self.connection
                self.connection.commit()
            except sqlite3.Error as error:
                self.connection.rollback()
                code = "storage_busy" if "locked" in str(error).lower() else "storage_invalid"
                raise FenceError(code, 503) from error
            except BaseException:
                self.connection.rollback()
                raise

    def close(self):
        with self._mutex:
            if self.connection is not None:
                self.connection.close()
                self.connection = None
            if self._fd is not None:
                os.close(self._fd)
                self._fd = None
