# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import json
import os

import pytest

from bagelvault.archive_org import RemoteState
from bagelvault.errors import ArchiverError, LockError, YouTubeBlockedError
from bagelvault.runner import (
    ArchiverRunner,
    RunLock,
    RunReport,
    build_collection_request,
)
from bagelvault.state import DiscoveredVideo, StateStore


def test_run_lock_excludes_concurrent_processes(tmp_path) -> None:
    path = tmp_path / "runner.lock"
    with RunLock(path), pytest.raises(LockError), RunLock(path):
        pass
    with RunLock(path):
        assert path.exists()
    # Lock file is kept after exit (OS lock released on close); re-acquiring works.
    with RunLock(path):
        assert path.exists()


def test_run_lock_replaces_dead_pid(tmp_path) -> None:
    path = tmp_path / "runner.lock"
    path.write_text(json.dumps({"pid": 99999999, "started_at": "old"}))
    with RunLock(path):
        payload = json.loads(path.read_text())
        assert payload["pid"] == os.getpid()


def test_collection_request_requires_complete_items(app_config, tmp_path) -> None:
    with StateStore(tmp_path / "state.sqlite3") as store:
        with pytest.raises(ArchiverError):
            build_collection_request(app_config, store)
        store.upsert_many(
            [
                DiscoveredVideo(
                    "AbC_-123xyZ",
                    "https://youtu.be/AbC_-123xyZ",
                    "A title",
                    "20240101",
                    10,
                    "videos",
                )
            ]
        )
        store.start_attempt("AbC_-123xyZ")
        store.mark_complete("AbC_-123xyZ", "theplainbagel-AbC_-123xyZ")
        text = build_collection_request(app_config, store)
    assert "info@archive.org" in text
    assert "https://archive.org/details/theplainbagel-AbC_-123xyZ" in text
    assert "non-commercial" in text
    assert "at least 50" in text


def test_cleanup_removes_completed_video_directory(app_config) -> None:
    from dataclasses import replace

    config = replace(app_config, cleanup_after_upload=True)
    runner = ArchiverRunner(config, __import__("logging").getLogger("test"))
    target = config.downloads_dir / "AbC_-123xyZ"
    target.mkdir(parents=True)
    (target / "x").write_text("x")
    runner._cleanup("AbC_-123xyZ")
    assert not target.exists()


class FakeArchiveClient:
    def __init__(self, state: RemoteState):
        self.state = state

    def remote_state(self, identifier: str, video_id: str) -> RemoteState:
        return self.state


def _prepared_store(tmp_path):
    store = StateStore(tmp_path / "state.sqlite3")
    store.open()
    store.upsert_many(
        [
            DiscoveredVideo(
                "AbC_-123xyZ",
                "https://youtu.be/AbC_-123xyZ",
                "A title",
                "20240101",
                10,
                "videos",
            )
        ]
    )
    store.start_attempt("AbC_-123xyZ")
    return store


def test_remote_complete_item_is_skipped(app_config, tmp_path) -> None:
    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    report = RunReport()
    store = _prepared_store(tmp_path)
    try:
        state = RemoteState(
            identifier="theplainbagel-AbC_-123xyZ",
            exists=True,
            owned=True,
            complete=True,
            youtube_id="AbC_-123xyZ",
            item_url="https://archive.org/details/theplainbagel-AbC_-123xyZ",
        )
        assert runner._remote_already_complete(
            FakeArchiveClient(state), "AbC_-123xyZ", "running", False, store, report
        )
        assert store.get("AbC_-123xyZ").status == "complete"
        assert report.skipped == 1
    finally:
        store.close()


def test_remote_collision_marks_failed(app_config, tmp_path) -> None:
    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    report = RunReport()
    store = _prepared_store(tmp_path)
    try:
        state = RemoteState(
            identifier="theplainbagel-AbC_-123xyZ",
            exists=True,
            owned=False,
            complete=True,
            youtube_id="OTHERVIDEO1",
            item_url="https://archive.org/details/theplainbagel-AbC_-123xyZ",
        )
        assert runner._remote_already_complete(
            FakeArchiveClient(state), "AbC_-123xyZ", "running", False, store, report
        )
        assert store.get("AbC_-123xyZ").status == "failed"
        assert report.failed == 1
    finally:
        store.close()


def test_blocked_video_refunds_attempt_and_is_not_failed(app_config, tmp_path, monkeypatch) -> None:
    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = _prepared_store(tmp_path)
    # _prepared_store already started one attempt; a blocked retry cycle starts another.
    report = RunReport()

    def _blocked(video_id):
        raise YouTubeBlockedError("blocked: set cookies_file")

    monkeypatch.setattr(runner.youtube, "fetch_video_info", _blocked)
    try:
        before = store.get("AbC_-123xyZ").attempts
        runner._resilient(store, None, "AbC_-123xyZ", report)
        record = store.get("AbC_-123xyZ")
        assert report.blocked is True
        assert report.failed == 0
        assert record.status == "pending"
        assert record.attempts == before  # +1 for this attempt, refunded on block
        assert runner._stop_if_blocked(report) is True
    finally:
        store.close()


def test_blocked_preserves_downloaded_status(app_config, tmp_path, monkeypatch) -> None:
    from bagelvault.state import STATUS_DOWNLOADED

    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = StateStore(tmp_path / "state.sqlite3")
    store.open()
    try:
        store.upsert_many([DiscoveredVideo("AbC_-123xyZ", "u", "A")])
        store.set_status("AbC_-123xyZ", STATUS_DOWNLOADED)

        def _blocked(video_id):
            raise YouTubeBlockedError("blocked")

        monkeypatch.setattr(runner.youtube, "fetch_video_info", _blocked)
        report = RunReport()
        runner._process_record(store, None, "AbC_-123xyZ", report)
        record = store.get("AbC_-123xyZ")
        assert report.blocked is True
        assert record.status == STATUS_DOWNLOADED  # ready bundle stays uploadable
        assert record.attempts == 0  # started (+1) then refunded
    finally:
        store.close()


def test_download_loop_stops_at_blocked_video(app_config, tmp_path, monkeypatch) -> None:
    from dataclasses import replace as _replace

    from bagelvault.errors import VideoUnavailableError
    from bagelvault.runner import RunOptions

    app_config = _replace(app_config, permission_acknowledged=True)
    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = StateStore(app_config.database_path)
    store.open()
    ids = ["AAAAAAAAAAA", "BBBBBBBBBBB", "CCCCCCCCCCC"]
    store.upsert_many([DiscoveredVideo(vid, "u", vid) for vid in ids])
    store.close()
    calls: list[str] = []

    def _fetch(video_id):
        calls.append(video_id)
        if video_id == "BBBBBBBBBBB":
            raise YouTubeBlockedError("blocked")
        raise VideoUnavailableError("gone")

    monkeypatch.setattr(runner.youtube, "fetch_video_info", _fetch)
    monkeypatch.setattr(runner, "_wait_online", lambda report, deadline=None: True)
    report = runner.download(RunOptions(discover=False, limit=3))
    assert calls == ["AAAAAAAAAAA", "BBBBBBBBBBB"]  # C never attempted
    assert report.blocked is True
    assert report.failed == 0
    assert report.unavailable == 1
    with StateStore(app_config.database_path) as check:
        third = check.get("CCCCCCCCCCC")
        assert third.status == "pending"
        assert third.attempts == 0
        second = check.get("BBBBBBBBBBB")
        assert second.status == "pending"
        assert second.attempts == 0
