# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import logging
import sqlite3

from bagelvault.backup import backup_state
from bagelvault.state import DiscoveredVideo, StateStore


def test_backup_state_copies_db_and_journal_and_prunes(app_config, tmp_path) -> None:
    logger = logging.getLogger("test-backup")
    with StateStore(app_config.database_path) as store:
        store.upsert_many([DiscoveredVideo("aaaaaaaaaaa", "u", "A")])
    journal_dir = app_config.state_dir / "upload-journal"
    journal_dir.mkdir(parents=True, exist_ok=True)
    (journal_dir / "theplainbagel-aaaaaaaaaaa.json").write_text('{"files": {}}')

    dest = backup_state(app_config, logger, keep=2)
    assert dest is not None and dest.is_dir()
    backed = sqlite3.connect(str(dest / "archive.sqlite3"))
    try:
        rows = backed.execute("select video_id from videos").fetchall()
    finally:
        backed.close()
    assert rows == [("aaaaaaaaaaa",)]
    assert (dest / "upload-journal" / "theplainbagel-aaaaaaaaaaa.json").is_file()

    # Pruning: create two more (names sort by timestamp; force ordering by
    # creating later backups in sequence) and assert only newest 2 remain.
    backup_state(app_config, logger, keep=2)
    backup_state(app_config, logger, keep=2)
    backups = sorted(p for p in (app_config.work_dir / "backups").iterdir() if p.is_dir())
    assert len(backups) == 2
