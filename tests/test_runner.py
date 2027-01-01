# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import json
import os

import pytest

from bagelvault.archive_org import RemoteState
from bagelvault.errors import (
    ArchiveOverloadedError,
    ArchiverError,
    LockError,
    RemoteIndexingPendingError,
    YouTubeBlockedError,
)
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
    def __init__(self, state: RemoteState, files_ok: bool = True):
        self.state = state
        self._files_ok = files_ok

    def remote_state(self, identifier: str, video_id: str) -> RemoteState:
        return self.state

    def remote_files_ok(self, identifier: str) -> bool:
        return self._files_ok

    def forget_journal(self, identifier: str) -> None:
        pass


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


def test_remote_complete_flag_with_bad_files_falls_through(app_config, tmp_path) -> None:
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
        assert (
            runner._remote_already_complete(
                FakeArchiveClient(state, files_ok=False),
                "AbC_-123xyZ",
                "running",
                False,
                store,
                report,
            )
            is False
        )
        assert store.get("AbC_-123xyZ").status != "complete"
    finally:
        store.close()


def test_verify_sweep_downgrades_definite_mismatch(app_config, tmp_path) -> None:
    from types import SimpleNamespace

    from bagelvault.errors import UploadVerificationError

    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = StateStore(tmp_path / "state.sqlite3")
    store.open()
    try:
        store.upsert_many([DiscoveredVideo("AbC_-123xyZ", "u", "A")])
        store.mark_complete("AbC_-123xyZ", "theplainbagel-AbC_-123xyZ")
        runner._completed_ids = ["AbC_-123xyZ"]

        def _bad(identifier, video_id, **kwargs):
            raise UploadVerificationError("Remote md5 differs for video.mp4")

        report = RunReport(completed=1)
        runner._verify_sweep(store, SimpleNamespace(verify_remote_item=_bad), report)
        record = store.get("AbC_-123xyZ")
        assert record.status == "downloaded"  # actually downgraded (was a no-op bug)
        assert record.attempts == 1  # downgrade consumed one attempt
        assert report.completed == 0 and report.failed == 1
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


def test_downloaded_prior_reuses_cached_info_without_youtube(
    app_config, tmp_path, monkeypatch
) -> None:
    import json as _json

    from bagelvault.runner import _fetch_or_cached_info
    from bagelvault.state import STATUS_DOWNLOADED

    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    bundle_dir = app_config.downloads_dir / "AbC_-123xyZ" / "bundle"
    bundle_dir.mkdir(parents=True)
    (bundle_dir / "source.info.json").write_text(
        _json.dumps({"id": "AbC_-123xyZ", "title": "cached"}), encoding="utf-8"
    )

    def _live_fetch(video_id):
        raise AssertionError("YouTube must not be contacted for a downloaded bundle")

    monkeypatch.setattr(runner.youtube, "fetch_video_info", _live_fetch)
    logger = __import__("logging").getLogger("test")
    info = _fetch_or_cached_info(
        app_config, runner.youtube, logger, "AbC_-123xyZ", False, STATUS_DOWNLOADED
    )
    assert info["title"] == "cached"


def test_requeue_missing_bundles(app_config, tmp_path) -> None:
    from bagelvault.state import STATUS_DOWNLOADED

    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = StateStore(tmp_path / "state.sqlite3")
    store.open()
    try:
        store.upsert_many(
            [
                DiscoveredVideo("AAAAAAAAAAA", "u", "missing bundle"),
                DiscoveredVideo("BBBBBBBBBBB", "u", "has bundle"),
            ]
        )
        store.set_status("AAAAAAAAAAA", STATUS_DOWNLOADED)
        store.set_status("BBBBBBBBBBB", STATUS_DOWNLOADED)
        bundle_dir = app_config.downloads_dir / "BBBBBBBBBBB" / "bundle"
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "source.info.json").write_text("{}", encoding="utf-8")
        runner._requeue_missing_bundles(store)
        assert store.get("AAAAAAAAAAA").status == "pending"
        assert store.get("BBBBBBBBBBB").status == STATUS_DOWNLOADED
    finally:
        store.close()


def test_stable_captured_at_reuses_existing_manifest(app_config, tmp_path) -> None:
    import json as _json

    from bagelvault.runner import _stable_captured_at

    assert _stable_captured_at(app_config, "AbC_-123xyZ").endswith("+00:00")
    bundle_dir = app_config.downloads_dir / "AbC_-123xyZ" / "bundle"
    bundle_dir.mkdir(parents=True)
    (bundle_dir / "archive-manifest.json").write_text(
        _json.dumps({"generated_at": "2026-01-02T03:04:05+00:00"}), encoding="utf-8"
    )
    assert _stable_captured_at(app_config, "AbC_-123xyZ") == "2026-01-02T03:04:05+00:00"


def test_run_pipeline_overlaps_download_with_upload(app_config, tmp_path, monkeypatch) -> None:
    import threading
    import time as _time
    from dataclasses import replace as _replace

    from bagelvault.runner import RunOptions

    app_config = _replace(app_config, permission_acknowledged=True, run_download_lookahead=1)
    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = StateStore(app_config.database_path)
    store.open()
    ids = ["AAAAAAAAAAA", "BBBBBBBBBBB", "CCCCCCCCCCC"]
    store.upsert_many([DiscoveredVideo(vid, "u", vid) for vid in ids])
    store.close()

    events: list[tuple] = []
    lock = threading.Lock()

    def _record(kind, vid):
        with lock:
            events.append((kind, vid, _time.monotonic()))

    def _fake_archive_client(*a, **k):
        from types import SimpleNamespace

        return SimpleNamespace(
            _upload_limiter=SimpleNamespace(current=lambda: 1),
            progress_bars=True,
            file_progress_hook=None,
            journal_dir=None,
        )

    def _fake_resilient(
        store_, client, video_id, report, reuse=False, force=False, deadline=None, hf_client=None
    ):
        if client is None:  # pipeline download phase
            _record("dl-start", video_id)
            _time.sleep(0.25)
            store_.set_status(video_id, "downloaded")
            report.downloaded += 1
            _record("dl-done", video_id)
        else:  # upload phase (main thread)
            _record("ul-start", video_id)
            _time.sleep(0.05)
            store_.mark_complete(video_id, f"theplainbagel-{video_id}")
            report.completed += 1
            _record("ul-done", video_id)

    monkeypatch.setattr(runner, "_resilient", _fake_resilient)
    monkeypatch.setattr(runner, "_wait_online", lambda report, deadline=None: True)
    monkeypatch.setattr(runner, "_remote_complete_resilient", lambda *a, **k: False)
    monkeypatch.setattr("bagelvault.runner.collection_exists", lambda name: True)
    monkeypatch.setattr(
        "bagelvault.runner.load_credentials",
        lambda required=True: __import__(
            "bagelvault.config", fromlist=["ArchiveCredentials"]
        ).ArchiveCredentials("access123", "secret123"),
    )
    monkeypatch.setattr("bagelvault.runner.ArchiveOrgClient", _fake_archive_client)
    monkeypatch.setattr(runner, "_make_hf_client", lambda: None)
    monkeypatch.setattr(runner, "_pace", lambda report: True)
    report = runner.run(RunOptions(discover=False, limit=3))
    assert report.completed == 3
    assert report.failed == 0
    # Overlap proof: item 2's download finished before item 2's upload
    # started, and item 1's upload started before item 2's download ended.
    idx = {(k, v): i for i, (k, v, _t) in enumerate(events)}
    assert idx[("ul-start", "AAAAAAAAAAA")] < idx[("dl-done", "BBBBBBBBBBB")]
    assert idx[("dl-done", "BBBBBBBBBBB")] < idx[("ul-start", "BBBBBBBBBBB")]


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


def test_overloaded_preserves_downloaded_and_refunds(app_config, tmp_path, monkeypatch) -> None:
    from bagelvault.state import STATUS_DOWNLOADED

    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = StateStore(tmp_path / "state.sqlite3")
    store.open()
    try:
        store.upsert_many([DiscoveredVideo("AbC_-123xyZ", "u", "A")])
        store.set_status("AbC_-123xyZ", STATUS_DOWNLOADED)

        def _overloaded(video_id):
            raise ArchiveOverloadedError("s3 is overloaded")

        monkeypatch.setattr(runner.youtube, "fetch_video_info", _overloaded)
        report = RunReport()
        runner._process_record(store, None, "AbC_-123xyZ", report)
        record = store.get("AbC_-123xyZ")
        assert report.overloaded is True
        assert report.failed == 0
        assert record.status == STATUS_DOWNLOADED
        assert record.attempts == 0
    finally:
        store.close()


def test_indexing_pending_parks_as_awaiting_verify(app_config, tmp_path, monkeypatch) -> None:
    from types import SimpleNamespace

    from bagelvault.state import STATUS_AWAITING_VERIFY

    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = StateStore(tmp_path / "state.sqlite3")
    store.open()
    try:
        store.upsert_many([DiscoveredVideo("AbC_-123xyZ", "u", "A")])
        monkeypatch.setattr(
            runner,
            "_fetch_video_info",
            lambda *a, **k: {"id": "AbC_-123xyZ", "title": "A", "duration": 1},
        )
        monkeypatch.setattr(
            "bagelvault.runner.build_archive_plan",
            lambda info: SimpleNamespace(warnings=(), renditions=(), master=None),
        )
        fake_bundle = SimpleNamespace(
            identifier="theplainbagel-AbC_-123xyZ",
            artifacts=(),
            total_size=0,
            manifest_artifact=None,
            checksum_artifact=None,
            plan=SimpleNamespace(as_dict=dict),
        )
        monkeypatch.setattr(runner.builder, "build", lambda *a, **k: fake_bundle)
        monkeypatch.setattr("bagelvault.runner.build_item_metadata_for_bundle", lambda *a, **k: {})

        def _pending(*a, **k):
            raise RemoteIndexingPendingError("listing lag")

        client = SimpleNamespace(archive_bundle=_pending)
        report = RunReport()
        runner._process_record(store, client, "AbC_-123xyZ", report)
        record = store.get("AbC_-123xyZ")
        assert record.status == STATUS_AWAITING_VERIFY
        assert record.attempts == 0  # refunded
        assert report.skipped == 1
        assert report.failed == 0
    finally:
        store.close()


def test_resilient_backoff_retries_after_overload(app_config, tmp_path, monkeypatch) -> None:
    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = _prepared_store(tmp_path)
    waits: list[int] = []
    calls = {"n": 0}

    def _fake_process(
        store_, client, video_id, report, reuse=False, force=False, deadline=None, hf_client=None
    ):
        calls["n"] += 1
        if calls["n"] == 1:
            report.overloaded = True
        else:
            report.downloaded += 1

    monkeypatch.setattr(runner, "_process_record", _fake_process)
    monkeypatch.setattr(runner, "_sleep_or_pause", lambda seconds: waits.append(seconds) or True)
    try:
        report = RunReport()
        runner._resilient(store, None, "AbC_-123xyZ", report)
        assert calls["n"] == 2
        assert waits == [60]
        assert report.overloaded is False
        assert report.downloaded == 1
    finally:
        store.close()


def test_resilient_gives_up_after_max_overload_retries(app_config, tmp_path, monkeypatch) -> None:
    runner = ArchiverRunner(app_config, __import__("logging").getLogger("test"))
    store = _prepared_store(tmp_path)
    waits: list[int] = []

    def _always_overloaded(
        store_,
        client,
        video_id,
        report,
        reuse=False,
        force=False,
        deadline=None,
        hf_client=None,
    ):
        report.overloaded = True

    monkeypatch.setattr(runner, "_process_record", _always_overloaded)
    monkeypatch.setattr(runner, "_sleep_or_pause", lambda seconds: waits.append(seconds) or True)
    try:
        store.close()
        store.open()
        report = RunReport()
        runner._resilient(store, None, "AbC_-123xyZ", report)
        assert waits == [60, 120, 240, 300]
        assert report.overloaded is True
        assert report.failed == 0
    finally:
        store.close()
