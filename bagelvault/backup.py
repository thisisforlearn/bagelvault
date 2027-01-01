# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal
"""Automatic state backups before mutating runs.

Copies the SQLite state DB (via the sqlite backup API, WAL-safe) and
the upload journal into work/backups/<timestamp>/, pruning to the
newest N. Restore manually: stop bagelvault, copy the files back over
work/state/archive.sqlite3 and work/state/upload-journal/.
"""

from __future__ import annotations

import logging
import shutil
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from .config import AppConfig

KEEP_BACKUPS = 10


def backup_state(
    config: AppConfig, logger: logging.Logger, keep: int = KEEP_BACKUPS
) -> Path | None:
    source_db = config.database_path
    if not source_db.is_file():
        return None
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    destination = config.work_dir / "backups" / stamp
    destination.mkdir(parents=True, exist_ok=True)
    target_db = destination / "archive.sqlite3"
    source = sqlite3.connect(f"file:{source_db}?mode=ro", uri=True)
    try:
        target = sqlite3.connect(str(target_db))
        try:
            source.backup(target)
        finally:
            target.close()
    finally:
        source.close()
    journal_src = config.state_dir / "upload-journal"
    if journal_src.is_dir():
        shutil.copytree(journal_src, destination / "upload-journal", dirs_exist_ok=True)
    logger.info("State backup written to %s", destination)
    _prune(config.work_dir / "backups", keep)
    return destination


def _prune(backups_dir: Path, keep: int) -> None:
    try:
        entries = sorted((p for p in backups_dir.iterdir() if p.is_dir()), key=lambda p: p.name)
    except OSError:
        return
    for old in entries[: max(0, len(entries) - keep)]:
        shutil.rmtree(old, ignore_errors=True)
