# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import functools
import sqlite3
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import TypeVar

from .errors import StateError
from .logging_utils import redact
from .utils import utc_iso

T = TypeVar("T")


def _serialized(method: Callable[..., T]) -> Callable[..., T]:
    """Serialize one store operation at a time (parallel upload workers
    share this store; each method's transaction stays atomic)."""

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        with self._lock:
            return method(self, *args, **kwargs)

    return wrapper


SCHEMA_VERSION = 1

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_PREPARED = "prepared"
STATUS_DOWNLOADED = "downloaded"
STATUS_UPLOADING = "uploading"
STATUS_COMPLETE = "complete"
STATUS_AWAITING_VERIFY = "awaiting_verify"
STATUS_FAILED = "failed"
STATUS_INTERRUPTED = "interrupted"
STATUS_LIVE = "live"
STATUS_UPCOMING = "upcoming"
STATUS_UNAVAILABLE = "unavailable"

ACTIVE_STATUSES = (STATUS_RUNNING, STATUS_PREPARED, STATUS_UPLOADING)
RETRYABLE_STATUSES = (
    STATUS_PENDING,
    STATUS_DOWNLOADED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    STATUS_LIVE,
    STATUS_UPCOMING,
    STATUS_AWAITING_VERIFY,
)
TERMINAL_STATUSES = (STATUS_COMPLETE, STATUS_UNAVAILABLE)


@dataclass(frozen=True)
class VideoRecord:
    video_id: str
    url: str
    title: str
    upload_date: str | None
    duration: int | None
    tab: str | None
    status: str
    item_id: str | None
    attempts: int
    last_error: str | None
    first_seen_at: str
    updated_at: str
    last_checked_at: str | None
    completed_at: str | None


@dataclass(frozen=True)
class DiscoveredVideo:
    video_id: str
    url: str
    title: str
    upload_date: str | None = None
    duration: int | None = None
    tab: str | None = None


class StateStore:
    def __init__(self, path: Path):
        self.path = path
        self._connection: sqlite3.Connection | None = None
        self._lock = threading.RLock()

    def __enter__(self) -> StateStore:
        self.open()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def open(self) -> None:
        if self._connection is not None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            connection = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
            connection.row_factory = sqlite3.Row
            mode_row = connection.execute("PRAGMA journal_mode=WAL").fetchone()
            if mode_row is None or str(mode_row[0]).lower() != "wal":
                connection.close()
                raise StateError(
                    f"State database {self.path} does not support WAL mode "
                    f"(got {mode_row[0] if mode_row else 'none'}); "
                    "move work/ onto a local filesystem"
                )
            # FULL (not NORMAL): a power cut must not lose the last commits,
            # e.g. mark_complete right before local files are deleted.
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute("PRAGMA busy_timeout=30000")
            integrity = connection.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or str(integrity[0]).lower() != "ok":
                connection.close()
                raise StateError(
                    f"State database {self.path} failed integrity_check: "
                    f"{integrity[0] if integrity else 'no result'}"
                )
            self._connection = connection
            try:
                self._migrate()
            except BaseException:
                connection.close()
                self._connection = None
                raise
        except sqlite3.Error as exc:
            self._connection = None
            raise StateError(f"Could not open state database {self.path}: {exc}") from exc

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    @property
    def connection(self) -> sqlite3.Connection:
        if self._connection is None:
            self.open()
        assert self._connection is not None
        return self._connection

    def _migrate(self) -> None:
        version = self.connection.execute("PRAGMA user_version").fetchone()[0]
        if version > SCHEMA_VERSION:
            raise StateError(
                f"State database schema {version} is newer than supported {SCHEMA_VERSION}"
            )
        if version == 0:
            with self.connection:
                self.connection.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS videos (
                        video_id TEXT PRIMARY KEY,
                        url TEXT NOT NULL,
                        title TEXT NOT NULL DEFAULT '',
                        upload_date TEXT,
                        duration INTEGER,
                        tab TEXT,
                        status TEXT NOT NULL DEFAULT 'pending',
                        item_id TEXT,
                        attempts INTEGER NOT NULL DEFAULT 0,
                        last_error TEXT,
                        first_seen_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        last_checked_at TEXT,
                        completed_at TEXT
                    );
                    CREATE INDEX IF NOT EXISTS idx_videos_status
                        ON videos(status, attempts, first_seen_at);
                    CREATE INDEX IF NOT EXISTS idx_videos_item_id ON videos(item_id);
                    """
                )
                self.connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    @_serialized
    def reset_stale(self) -> int:
        # An interrupted attempt is not a failure: refund it, so stopping
        # (Ctrl+C / kill) and resuming never burns attempts toward
        # max_attempts for work that never completed. Refund only applies
        # to prepared/uploading (network-bound phases a hard kill can
        # interrupt); a running record that keeps dying (deterministic
        # crash loop in download/build) still burns attempts and strands
        # loudly instead of looping forever.
        placeholders = ",".join("?" for _ in ACTIVE_STATUSES)
        with self.connection:
            cursor = self.connection.execute(
                f"""
                UPDATE videos
                SET status = ?, updated_at = ?, last_error = ?,
                    attempts = CASE
                        WHEN status IN (?, ?)
                        THEN MAX(attempts - 1, 0)
                        ELSE attempts
                    END
                WHERE status IN ({placeholders})
                """,
                (
                    STATUS_INTERRUPTED,
                    utc_iso(),
                    "Previous process stopped before the video finished",
                    STATUS_PREPARED,
                    STATUS_UPLOADING,
                    *ACTIVE_STATUSES,
                ),
            )
        return cursor.rowcount

    @_serialized
    def upsert_many(self, videos: Iterable[DiscoveredVideo]) -> int:
        now = utc_iso()
        rows = [
            (
                video.video_id,
                video.url,
                video.title,
                video.upload_date,
                video.duration,
                video.tab,
                now,
                now,
            )
            for video in videos
        ]
        if not rows:
            return 0
        with self.connection:
            self.connection.executemany(
                """
                INSERT INTO videos (
                    video_id, url, title, upload_date, duration, tab,
                    status, attempts, first_seen_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?)
                ON CONFLICT(video_id) DO UPDATE SET
                    url = excluded.url,
                    title = CASE
                        WHEN excluded.title <> '' THEN excluded.title
                        ELSE videos.title
                    END,
                    upload_date = COALESCE(excluded.upload_date, videos.upload_date),
                    duration = COALESCE(excluded.duration, videos.duration),
                    tab = COALESCE(excluded.tab, videos.tab),
                    updated_at = excluded.updated_at
                """,
                rows,
            )
        return len(rows)

    @_serialized
    def get(self, video_id: str) -> VideoRecord | None:
        row = self.connection.execute(
            "SELECT * FROM videos WHERE video_id = ?", (video_id,)
        ).fetchone()
        return _record(row) if row else None

    @_serialized
    def list_all(self) -> list[VideoRecord]:
        rows = self.connection.execute(
            "SELECT * FROM videos ORDER BY first_seen_at, video_id"
        ).fetchall()
        return [_record(row) for row in rows]

    @_serialized
    def candidates(
        self,
        *,
        max_attempts: int,
        limit: int | None = None,
        only_ids: Iterable[str] | None = None,
    ) -> list[VideoRecord]:
        statuses = ",".join("?" for _ in RETRYABLE_STATUSES)
        parameters: list[object] = [*RETRYABLE_STATUSES, max_attempts]
        sql = f"""
            SELECT * FROM videos
            WHERE status IN ({statuses})
              AND (attempts < ? OR status IN ('live', 'upcoming'))
        """
        ids = list(only_ids) if only_ids is not None else []
        if only_ids is not None and not ids:
            return []  # explicit empty selection = no candidates, never "everything"
        if ids:
            placeholders = ",".join("?" for _ in ids)
            sql += f" AND video_id IN ({placeholders})"
            parameters.extend(ids)
        sql += """
            ORDER BY
                CASE status
                    WHEN 'pending' THEN 0
                    WHEN 'interrupted' THEN 1
                    WHEN 'live' THEN 2
                    WHEN 'upcoming' THEN 3
                    ELSE 4
                END,
                first_seen_at,
                video_id
        """
        if limit is not None:
            sql += " LIMIT ?"
            parameters.append(limit)
        rows = self.connection.execute(sql, parameters).fetchall()
        return [_record(row) for row in rows]

    @_serialized
    def start_attempt(self, video_id: str) -> None:
        now = utc_iso()
        with self.connection:
            cursor = self.connection.execute(
                """
                UPDATE videos
                SET status = ?, attempts = attempts + 1, updated_at = ?,
                    last_checked_at = ?, last_error = NULL
                WHERE video_id = ?
                """,
                (STATUS_RUNNING, now, now, video_id),
            )
        if cursor.rowcount != 1:
            raise StateError(f"Unknown video in state database: {video_id}")

    @_serialized
    def set_status(
        self,
        video_id: str,
        status: str,
        *,
        error: str | None = None,
        item_id: str | None = None,
    ) -> None:
        now = utc_iso()
        with self.connection:
            cursor = self.connection.execute(
                """
                UPDATE videos
                SET status = ?, last_error = ?, updated_at = ?,
                    last_checked_at = ?,
                    item_id = COALESCE(?, item_id)
                WHERE video_id = ?
                """,
                (status, _short_error(error), now, now, item_id, video_id),
            )
        if cursor.rowcount != 1:
            raise StateError(f"Unknown video in state database: {video_id}")

    @_serialized
    def set_status_if_not_complete(
        self,
        video_id: str,
        status: str,
        *,
        error: str | None = None,
        item_id: str | None = None,
    ) -> bool:
        """Atomic conditional transition: never overwrite a completed
        record (pipeline workers racing a remote-complete mark)."""
        now = utc_iso()
        with self.connection:
            cursor = self.connection.execute(
                """
                UPDATE videos
                SET status = ?, last_error = ?, updated_at = ?,
                    last_checked_at = ?,
                    item_id = COALESCE(?, item_id)
                WHERE video_id = ? AND status <> 'complete'
                """,
                (status, _short_error(error), now, now, item_id, video_id),
            )
        return cursor.rowcount == 1

    @_serialized
    def downgrade_completed(self, video_id: str, error: str) -> bool:
        """Sweep repair path: complete -> downloaded, consuming one
        attempt so repair cycles are bounded by max_attempts."""
        now = utc_iso()
        with self.connection:
            cursor = self.connection.execute(
                """
                UPDATE videos
                SET status = ?, attempts = attempts + 1, last_error = ?,
                    updated_at = ?, last_checked_at = ?, completed_at = NULL
                WHERE video_id = ? AND status = 'complete'
                """,
                (STATUS_DOWNLOADED, _short_error(error), now, now, video_id),
            )
        return cursor.rowcount == 1

    @_serialized
    def mark_complete(self, video_id: str, item_id: str) -> None:
        now = utc_iso()
        with self.connection:
            cursor = self.connection.execute(
                """
                UPDATE videos
                SET status = ?, item_id = ?, last_error = NULL,
                    updated_at = ?, last_checked_at = ?, completed_at = ?
                WHERE video_id = ?
                """,
                (STATUS_COMPLETE, item_id, now, now, now, video_id),
            )
        if cursor.rowcount != 1:
            raise StateError(f"Unknown video in state database: {video_id}")

    @_serialized
    def update_metadata(
        self,
        video_id: str,
        *,
        title: str | None = None,
        upload_date: str | None = None,
        duration: int | None = None,
        item_id: str | None = None,
    ) -> None:
        with self.connection:
            self.connection.execute(
                """
                UPDATE videos
                SET title = COALESCE(?, title),
                    upload_date = COALESCE(?, upload_date),
                    duration = COALESCE(?, duration),
                    item_id = COALESCE(?, item_id),
                    updated_at = ?
                WHERE video_id = ?
                """,
                (title, upload_date, duration, item_id, utc_iso(), video_id),
            )

    @_serialized
    def refund_attempt(self, video_id: str) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE videos SET attempts = MAX(attempts - 1, 0) WHERE video_id = ?",
                (video_id,),
            )

    @_serialized
    def counts(self) -> dict[str, int]:
        rows = self.connection.execute(
            "SELECT status, COUNT(*) AS total FROM videos GROUP BY status"
        ).fetchall()
        return {row["status"]: int(row["total"]) for row in rows}

    @_serialized
    def complete_records(self) -> list[VideoRecord]:
        rows = self.connection.execute(
            "SELECT * FROM videos WHERE status = ? ORDER BY completed_at, video_id",
            (STATUS_COMPLETE,),
        ).fetchall()
        return [_record(row) for row in rows]

    @_serialized
    def reset_failed(self) -> int:
        with self.connection:
            cursor = self.connection.execute(
                """
                UPDATE videos
                SET status = ?, attempts = 0, last_error = NULL, updated_at = ?
                WHERE status IN (?, ?)
                """,
                (STATUS_PENDING, utc_iso(), STATUS_FAILED, STATUS_INTERRUPTED),
            )
        return cursor.rowcount

    @_serialized
    def checkpoint(self) -> None:
        self.connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")


def _record(row: sqlite3.Row) -> VideoRecord:
    return VideoRecord(
        video_id=row["video_id"],
        url=row["url"],
        title=row["title"],
        upload_date=row["upload_date"],
        duration=row["duration"],
        tab=row["tab"],
        status=row["status"],
        item_id=row["item_id"],
        attempts=row["attempts"],
        last_error=row["last_error"],
        first_seen_at=row["first_seen_at"],
        updated_at=row["updated_at"],
        last_checked_at=row["last_checked_at"],
        completed_at=row["completed_at"],
    )


def _short_error(error: str | None, limit: int = 4000) -> str | None:
    if error is None:
        return None
    # Redact at rest: last_error is persisted in the DB, bypassing log filters.
    import os

    value = redact(
        error.strip(),
        [os.environ.get("IA_ACCESS_KEY", ""), os.environ.get("IA_SECRET_KEY", "")],
    )
    return value[:limit] if value else None
