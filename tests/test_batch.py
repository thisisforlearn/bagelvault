# SPDX-License-Identifier: GPL-3.0-or-later

from __future__ import annotations

from plainbagel_archiver.state import STATUS_DOWNLOADED, DiscoveredVideo, StateStore


def test_downloaded_survives_restart(tmp_path) -> None:
    with StateStore(tmp_path / "s.sqlite3") as store:
        store.upsert_many([DiscoveredVideo("aaaaaaaaaaa", "u", "A")])
        store.set_status("aaaaaaaaaaa", STATUS_DOWNLOADED)
        assert store.reset_stale() == 0
        assert store.get("aaaaaaaaaaa").status == STATUS_DOWNLOADED
