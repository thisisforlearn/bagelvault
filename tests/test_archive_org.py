# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import hashlib
import json
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from bagelvault.archive_org import (
    AdaptiveLimiter,
    ArchiveOrgClient,
    _clean_metadata,
    _file_size,
    _is_congested,
    _metadata_first,
    is_archive_overloaded,
)
from bagelvault.artifacts import Artifact
from bagelvault.config import ArchiveCredentials
from bagelvault.errors import (
    ArchiveOverloadedError,
    ItemCollisionError,
    RemoteIndexingPendingError,
    UploadVerificationError,
)
from bagelvault.utils import md5_file, sha256_file


class FakeItem:
    def __init__(self, metadata):
        self.identifier = metadata.get("identifier", "theplainbagel-AbC_-123xyZ")
        self.exists = bool(metadata)
        self.item_metadata = {"is_collection": False}
        self.metadata = metadata
        self.modified = None

    def refresh(self, **kwargs):
        return None

    def get_files(self):
        return []

    def modify_metadata(self, metadata, **kwargs):
        self.modified = metadata
        return None


def test_hash_cache_and_invalidation(tmp_path) -> None:
    path = tmp_path / "f.bin"
    path.write_bytes(b"hello")
    first = sha256_file(path)
    assert sha256_file(path) == first  # cached
    assert md5_file(path) == md5_file(path)
    path.write_bytes(b"world")  # same size, new mtime
    stat = path.stat()
    import os

    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
    assert sha256_file(path) != first  # mtime change invalidates


def test_congestion_detection() -> None:
    mib = 1024 * 1024
    assert _is_congested(1200, 10 * mib)  # 120s/MiB on a big file: congested
    assert not _is_congested(20, 10 * mib)  # healthy 2s/MiB
    assert not _is_congested(1200, 1 * mib)  # small files ignored (startup noise)


def test_journal_skips_resend_and_forgets(app_config, logger, tmp_path) -> None:
    import time as _time

    bundle = _bundle_for(tmp_path)
    artifact = bundle.artifacts[0]
    client = ArchiveOrgClient(app_config, ArchiveCredentials("access123", "secret123"), logger)
    client.journal_dir = tmp_path / "journal"
    client._get_item = lambda *a, **k: SimpleNamespace(exists=False)
    client._journal_record(bundle, artifact)
    entry = client._journal_entry(bundle, artifact)
    assert entry is not None and entry["sha256"] == artifact.sha256

    class ExplodingItem:
        def upload(self, *a, **k):
            raise AssertionError("must not re-send a journaled file")

    # Fresh journal entry: skip without calling upload (listing lags).
    assert client._upload_one_file(ExplodingItem(), bundle, artifact, {}) == 1
    # Wrong sha in journal does not count as sent.
    other = SimpleNamespace(
        remote_name=artifact.remote_name, sha256="0" * 64, size=artifact.size, path=artifact.path
    )
    assert client._journal_entry(bundle, other) is None
    # Expired entry (still not in listing): dropped and really re-sent.
    entry["sent_at"] = _time.time() - client.JOURNAL_EXPIRY_SECONDS - 1
    client._journal_write(bundle.identifier, bundle.video_id, {artifact.remote_name: entry})
    fake = FakeUploadItem(bundle.identifier)
    assert client._upload_one_file(fake, bundle, artifact, {}) == 1
    assert artifact.remote_name in fake.files
    client.forget_journal(bundle.identifier)
    assert client._journal_entry(bundle, artifact) is None


def test_upload_deadline_formula() -> None:
    from bagelvault.archive_org import _upload_deadline_seconds

    mib = 1024 * 1024
    assert _upload_deadline_seconds(10 * mib) == 600.0  # floor
    assert _upload_deadline_seconds(57 * mib) == 684.0
    assert _upload_deadline_seconds(938 * mib) == 10800.0  # cap: live-verified size


def test_deadline_reader_aborts_and_reports(tmp_path) -> None:
    from bagelvault.archive_org import _DeadlineReader

    path = tmp_path / "f.bin"
    path.write_bytes(b"hello world")
    sent: list[int] = []
    with open(path, "rb") as handle:
        reader = _DeadlineReader(handle, deadline_seconds=-1, on_progress=sent.append)
        with pytest.raises(TimeoutError):
            reader.read(4)
        assert reader.timed_out is True
    with open(path, "rb") as handle:
        reader2 = _DeadlineReader(handle, deadline_seconds=60, on_progress=sent.append)
        assert reader2.read(5) == b"hello"
        assert sent[-1] == 5


def test_direct_put_path_sends_file(app_config, logger, tmp_path) -> None:
    bundle = _bundle_for(tmp_path)
    artifact = bundle.artifacts[0]
    client = ArchiveOrgClient(app_config, ArchiveCredentials("access123", "secret123"), logger)
    client.use_direct_put = True
    seen: dict = {}

    class FakeSession:
        def put(self, url, data=None, headers=None, timeout=None):
            seen["url"] = url
            seen["headers"] = headers
            body = b""
            while True:
                chunk = data.read(65536)
                if not chunk:
                    break
                body += chunk
            seen["body_len"] = len(body)
            return SimpleNamespace(status_code=200)

    client._thread_session = lambda: FakeSession()
    events: list[tuple] = []
    client.file_progress_hook = lambda *a: events.append(a)
    client._get_item = lambda *a, **k: SimpleNamespace(exists=False)
    assert client._upload_one_file(object(), bundle, artifact, {}) == 1
    assert seen["url"].endswith(f"/{bundle.identifier}/{artifact.remote_name}")
    assert seen["headers"]["x-amz-auto-make-bucket"] == "1"
    assert seen["body_len"] == artifact.size
    assert any(e[0] == "file_progress" for e in events)
    assert any(e[0] == "file_sent" for e in events)


def test_file_progress_hook_events(app_config, logger, tmp_path) -> None:
    bundle = _bundle_for(tmp_path)
    events: list[tuple] = []
    client = ArchiveOrgClient(app_config, ArchiveCredentials("access123", "secret123"), logger)
    client.file_progress_hook = lambda *a: events.append(a)
    client._get_item = lambda *a, **k: SimpleNamespace(exists=False)
    fake = FakeUploadItem(bundle.identifier)
    assert client._upload_one_file(fake, bundle, bundle.artifacts[0], {}) == 1
    kinds = [e[0] for e in events]
    assert kinds[0] == "file_start"
    assert "file_sent" in kinds and "file_done" in kinds
    assert all(e[1] == bundle.video_id for e in events)


def test_parallel_mode_disables_library_progress_bars(app_config, logger, tmp_path) -> None:
    bundle = _bundle_for(tmp_path)
    captured: dict = {}

    class RecordingItem:
        exists = False
        metadata = None
        identifier = bundle.identifier
        item_metadata = None

        def upload(self, files, metadata, **kwargs):
            captured.update(kwargs)
            return [SimpleNamespace(status_code=200)]

    client = ArchiveOrgClient(
        app_config, ArchiveCredentials("access123", "secret123"), logger
    )  # shipped config: upload_max_concurrency=8 (parallel)
    client._get_item = lambda *a, **k: RecordingItem()
    assert (
        client._upload_one_file(
            RecordingItem(), bundle, bundle.artifacts[0], {"youtube_id": "AbC_-123xyZ"}
        )
        == 1
    )
    assert captured.get("verbose") is False


def test_congestion_cut_for_long_inflight(app_config, logger) -> None:
    import time as _time

    client = ArchiveOrgClient(app_config, ArchiveCredentials("access123", "secret123"), logger)
    client._upload_limiter._value = 8.0
    client._inflight_since[("theplainbagel-x", "big.mp4")] = _time.monotonic() - 700
    with client._upload_gate:
        client._check_inflight_alarms_locked()
    assert client._upload_limiter.current() == 4  # halved once
    with client._upload_gate:
        client._check_inflight_alarms_locked()
    assert client._upload_limiter.current() == 4  # no repeated cut within window


def test_adaptive_limiter_aimd() -> None:
    limiter = AdaptiveLimiter(max_concurrency=8)
    assert limiter.current() == 2  # cautious start
    for _ in range(30):
        limiter.on_success()
    assert 4 <= limiter.current() <= 8  # ramped up under success
    limiter.on_overload()
    assert limiter.current() <= 4  # halved on overload
    for _ in range(10):
        limiter.on_overload()
    assert limiter.current() == 1  # floor: never zero
    assert AdaptiveLimiter(max_concurrency=1).current() == 1


def test_parallel_waves_upload_concurrently(app_config, logger, tmp_path) -> None:
    from dataclasses import replace

    bundle = _bundle_for(tmp_path)
    fake = SlowUploadItem(bundle.identifier)
    client = ArchiveOrgClient(
        replace(app_config, upload_max_concurrency=4),
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    client._download_remote_file = lambda identifier, name, max_bytes: (
        tmp_path / name
    ).read_bytes()
    result = client.archive_bundle(bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"})
    assert result.status == "complete"
    assert result.uploaded_files == len(bundle.artifacts)
    assert fake.peak >= 2  # files really overlapped in time


def _stale_sha_client(app_config, logger, tmp_path, fake):
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake

    def _download(identifier, name, max_bytes):
        if name == "SHA256SUMS":
            return b"stale-checksums\n"
        return (tmp_path / name).read_bytes()

    client._download_remote_file = _download
    return client


def test_stale_remote_sha_after_upload_still_completes(app_config, logger, tmp_path) -> None:
    # Completion is on listing+sizes now; checksum verification is deferred
    # to the runner sweep (strict there), so a lagging/stale remote SHA
    # served right after upload must not block or fail the upload.
    bundle = _bundle_for(tmp_path)
    fake = FakeUploadItem(bundle.identifier)
    client = _stale_sha_client(app_config, logger, tmp_path, fake)
    result = client.archive_bundle(bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"})
    assert result.status == "complete"


def test_finish_prepared_completes_on_listing(app_config, logger, tmp_path) -> None:
    # Prepared finish also completes on listing+sizes; the strict checksum
    # check lives in verify_remote_item (used by the runner sweep).
    bundle = _bundle_for(tmp_path)
    fake = FakeUploadItem(bundle.identifier)
    fake.exists = True
    fake.metadata = {
        "youtube_id": "AbC_-123xyZ",
        "identifier": bundle.identifier,
        "archive_status": "uploading",
    }
    for artifact in bundle.artifacts:
        fake.files[artifact.remote_name] = SimpleNamespace(
            name=artifact.remote_name, size=artifact.size
        )
    client = _stale_sha_client(app_config, logger, tmp_path, fake)
    result = client.finish_prepared_bundle(
        bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"}
    )
    assert result.status == "complete"
    # ...and the strict remote verifier does reject the stale SHA when run.
    with pytest.raises(UploadVerificationError):
        client.verify_remote_item(bundle.identifier, bundle.video_id)


def test_indexing_timeout_is_pending_not_failure(app_config, logger) -> None:
    from dataclasses import replace

    client = ArchiveOrgClient(
        replace(app_config, verify_poll_seconds=0),
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    item = SimpleNamespace(
        refresh=lambda **kwargs: None,
        get_files=list,
    )
    with pytest.raises(RemoteIndexingPendingError, match="verification resumes"):
        client._wait_for_expected_files(
            item, "theplainbagel-AbC_-123xyZ", {"video.mp4": 10}, timeout_seconds=0
        )


def test_archive_overloaded_detection() -> None:
    assert is_archive_overloaded(
        "error uploading x.mp4: Please reduce your request rate. "
        "- total_tasks_queued exceeds global_limit"
    )
    assert is_archive_overloaded("warning: s3 is overloaded, sleeping")
    assert is_archive_overloaded(
        "MaxRetryError(\"HTTPSConnectionPool(host='s3.us.archive.org'): Max retries "
        "exceeded with url: /item/video.mp4 (Caused by SSLError(SSLEOFError(8, "
        "'EOF occurred in violation of protocol (_ssl.c:2427)')))\")"
    )
    assert is_archive_overloaded("Read timed out. (read timeout=1800)")
    assert is_archive_overloaded("502 Bad Gateway from s3")
    assert is_archive_overloaded(
        "Failed to get necessary short term bucket lock for theplainbagel-x, please try again"
    )
    assert not is_archive_overloaded("HTTP Error 404: Not Found")
    assert not is_archive_overloaded("authentication failed")


def _bundle_for(
    tmp_path, name="video.mp4", identifier="theplainbagel-AbC_-123xyZ", video_id="AbC_-123xyZ"
):
    payload = tmp_path / name
    payload.write_bytes(b"payload")
    checksum_path = tmp_path / "SHA256SUMS"
    checksum_path.write_text(f"{sha256_file(payload)}  {name}\n", encoding="utf-8")
    manifest_path = tmp_path / "archive-manifest.json"
    manifest_path.write_text("{}", encoding="utf-8")
    artifacts = (
        Artifact(payload, name, "video", sha256_file(payload), payload.stat().st_size, "video"),
        Artifact(
            checksum_path,
            "SHA256SUMS",
            "checksums",
            sha256_file(checksum_path),
            checksum_path.stat().st_size,
            "checksums",
        ),
        Artifact(
            manifest_path,
            "archive-manifest.json",
            "manifest",
            sha256_file(manifest_path),
            manifest_path.stat().st_size,
            "manifest",
        ),
    )
    return SimpleNamespace(
        video_id=video_id,
        identifier=identifier,
        total_size=sum(item.size for item in artifacts),
        artifacts=artifacts,
        checksum_artifact=artifacts[1],
        manifest_artifact=artifacts[2],
    )


def test_archive_bundle_overload_raises_overloaded_error(app_config, logger, tmp_path) -> None:
    bundle = _bundle_for(tmp_path)
    fake = FakeUploadItem(bundle.identifier)

    def _upload(files, metadata, **kwargs):
        raise RuntimeError(
            "error uploading video.mp4: Please reduce your request rate. "
            "- total_tasks_queued exceeds global_limit"
        )

    fake.upload = _upload
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    with pytest.raises(ArchiveOverloadedError, match="overloaded"):
        client.archive_bundle(bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"})


def test_ssl_eof_upload_failure_is_overloaded(app_config, logger, tmp_path) -> None:
    bundle = _bundle_for(tmp_path)
    fake = SslEofItem(bundle.identifier)
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    with pytest.raises(ArchiveOverloadedError):
        client.archive_bundle(bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"})


def test_landed_file_not_reuploaded_after_overload_error(app_config, logger, tmp_path) -> None:
    bundle = _bundle_for(tmp_path)
    fake = LandedThenOverloadItem(bundle.identifier)
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    client._download_remote_file = lambda identifier, name, max_bytes: (
        tmp_path / name
    ).read_bytes()
    result = client.archive_bundle(bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"})
    assert result.status == "complete"
    # Each file sent exactly once: the landed file was not re-uploaded.
    # (Order is largest-first now, so compare as multisets.)
    assert sorted(fake.calls) == sorted(artifact.remote_name for artifact in bundle.artifacts)


def test_transient_file_failure_retried_once(app_config, logger, tmp_path) -> None:
    from dataclasses import replace

    bundle = _bundle_for(tmp_path)
    fake = TransientFailItem(bundle.identifier)
    client = ArchiveOrgClient(
        replace(app_config, upload_retries_sleep=0),
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    client._download_remote_file = lambda identifier, name, max_bytes: (
        tmp_path / name
    ).read_bytes()
    result = client.archive_bundle(bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"})
    assert result.status == "complete"
    # Exactly one file was sent twice (its failure + successful retry);
    # which one depends on largest-first submission order.
    counts = {name: fake.calls.count(name) for name in fake.calls}
    assert sorted(counts.values()) == [1, 1, 2]


def test_metadata_helpers() -> None:
    assert _metadata_first(["a", "b"]) == "a"
    assert _metadata_first(None) is None
    assert _file_size(SimpleNamespace(size="12")) == 12
    assert _file_size(SimpleNamespace(size=None, metadata={"size": "9"})) == 9
    cleaned = _clean_metadata({"a": "", "b": None, "c": ["x"], "d": 2})
    assert cleaned == {"c": ["x"], "d": 2}


def test_remote_state_detects_collision(app_config, logger) -> None:
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    fake = FakeItem(
        {
            "identifier": "theplainbagel-AbC_-123xyZ",
            "youtube_id": "OTHERVIDEO1",
            "archive_status": "complete",
        }
    )
    client._get_item = lambda *args, **kwargs: fake
    state = client.remote_state("theplainbagel-AbC_-123xyZ", "AbC_-123xyZ")
    assert state.exists
    assert not state.owned
    assert state.complete


def test_archive_bundle_refuses_collision(app_config, logger, monkeypatch) -> None:
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    fake = FakeItem(
        {
            "identifier": "theplainbagel-AbC_-123xyZ",
            "youtube_id": "OTHERVIDEO1",
        }
    )
    client._get_item = lambda *args, **kwargs: fake
    bundle = SimpleNamespace(
        identifier="theplainbagel-AbC_-123xyZ",
        video_id="AbC_-123xyZ",
        total_size=10,
        artifacts=(),
        checksum_artifact=None,
        manifest_artifact=None,
    )
    with pytest.raises(ItemCollisionError):
        client._assert_owned_item(fake, bundle)


def test_verify_remote_item_checks_manifest_and_checksums(app_config, logger) -> None:
    checksums = b"abc  file.txt\n"
    checksum_entry = {
        "name": "SHA256SUMS",
        "sha256": hashlib.sha256(checksums).hexdigest(),
    }
    manifest = json.dumps(
        {
            "files": [{"name": "file.txt", "size": 3}],
            "checksum_file": checksum_entry,
        }
    ).encode()
    manifest_hash = hashlib.sha256(manifest).hexdigest()
    fake = FakeItem(
        {
            "identifier": "theplainbagel-AbC_-123xyZ",
            "youtube_id": "AbC_-123xyZ",
            "archive_status": "complete",
            "archive_manifest_sha256": manifest_hash,
        }
    )
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    client._wait_for_expected_files = lambda *args, **kwargs: 2
    downloads = {
        "archive-manifest.json": manifest,
        "SHA256SUMS": checksums,
    }
    client._download_remote_file = lambda identifier, name, max_bytes: downloads[name]
    result = client.verify_remote_item("theplainbagel-AbC_-123xyZ", "AbC_-123xyZ")
    assert result.status == "verified"
    assert result.manifest_sha256 == manifest_hash


def test_verify_remote_item_rejects_bad_manifest_hash(app_config, logger) -> None:
    fake = FakeItem(
        {
            "identifier": "theplainbagel-AbC_-123xyZ",
            "youtube_id": "AbC_-123xyZ",
            "archive_status": "complete",
            "archive_manifest_sha256": "0" * 64,
        }
    )
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    client._download_remote_file = lambda *args, **kwargs: b"{}"
    with pytest.raises(UploadVerificationError):
        client.verify_remote_item("theplainbagel-AbC_-123xyZ", "AbC_-123xyZ")


def test_add_to_collection(app_config, logger) -> None:
    fake = FakeItem(
        {
            "identifier": "theplainbagel-AbC_-123xyZ",
            "youtube_id": "AbC_-123xyZ",
            "collection": ["opensource_movies"],
        }
    )
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    assert client.add_to_collection(
        "theplainbagel-AbC_-123xyZ", "AbC_-123xyZ", "theplainbagel-archive"
    )
    assert fake.modified == {"collection": ["opensource_movies", "theplainbagel-archive"]}
    fake.metadata["collection"] = fake.modified["collection"]
    assert not client.add_to_collection(
        "theplainbagel-AbC_-123xyZ", "AbC_-123xyZ", "theplainbagel-archive"
    )


class FakeUploadItem:
    def __init__(self, identifier: str):
        self.identifier = identifier
        self.exists = False
        self.item_metadata = {"is_collection": False}
        self.metadata = {}
        self.files = {}
        self.derived = False

    def refresh(self, **kwargs):
        return None

    def get_files(self):
        return list(self.files.values())

    def upload(self, files, metadata, **kwargs):
        self.exists = True
        self.metadata.update(metadata)
        for name in files:
            path = Path(name)
            self.files[path.name] = SimpleNamespace(name=path.name, size=path.stat().st_size)
        return [SimpleNamespace(status_code=200) for _ in files]

    def modify_metadata(self, metadata, **kwargs):
        self.metadata.update(metadata)

    def derive(self, **kwargs):
        self.derived = True


class SslEofItem(FakeUploadItem):
    def upload(self, files, metadata, **kwargs):
        raise RuntimeError(
            "MaxRetryError(\"HTTPSConnectionPool(host='s3.us.archive.org', port=443): "
            "Max retries exceeded with url: /theplainbagel-AbC_-123xyZ/video.mp4 "
            "(Caused by SSLError(SSLEOFError(8, 'EOF occurred in violation of "
            "protocol (_ssl.c:2427)')))\")"
        )


class SlowUploadItem(FakeUploadItem):
    def __init__(self, identifier):
        super().__init__(identifier)
        self._lock = threading.Lock()
        self._active = 0
        self.peak = 0

    def upload(self, files, metadata, **kwargs):
        with self._lock:
            self._active += 1
            self.peak = max(self.peak, self._active)
        try:
            time.sleep(0.05)
            return super().upload(files, metadata, **kwargs)
        finally:
            with self._lock:
                self._active -= 1


class GlobalSlowItem(FakeUploadItem):
    """Shared class-level in-flight counter across all instances."""

    _shared_lock = threading.Lock()
    _shared_active = 0
    _shared_peak = 0

    @classmethod
    def reset_peak(cls) -> None:
        with cls._shared_lock:
            cls._shared_active = 0
            cls._shared_peak = 0

    @classmethod
    def peak(cls) -> int:
        return cls._shared_peak

    def upload(self, files, metadata, **kwargs):
        cls = type(self)
        with cls._shared_lock:
            cls._shared_active += 1
            cls._shared_peak = max(cls._shared_peak, cls._shared_active)
        try:
            time.sleep(0.05)
            return super().upload(files, metadata, **kwargs)
        finally:
            with cls._shared_lock:
                cls._shared_active -= 1


def test_global_gate_caps_concurrency_across_bundles(app_config, logger, tmp_path) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from dataclasses import replace

    GlobalSlowItem.reset_peak()
    bundles = []
    fakes = {}
    dirs = {}
    for suffix, vid in (("a", "AbC_-123xyZ"), ("b", "XyZ_-123AbC")):
        subdir = tmp_path / suffix
        subdir.mkdir()
        bundle = _bundle_for(subdir, identifier=f"theplainbagel-{vid}", video_id=vid)
        bundles.append(bundle)
        fakes[bundle.identifier] = GlobalSlowItem(bundle.identifier)
        dirs[bundle.identifier] = subdir
    client = ArchiveOrgClient(
        replace(app_config, upload_max_concurrency=2),
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda identifier, **kw: fakes[identifier]
    client._download_remote_file = lambda identifier, name, max_bytes: (
        dirs[identifier] / name
    ).read_bytes()
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                lambda b: client.archive_bundle(b, {"youtube_id": b.video_id, "title": "A title"}),
                bundles,
            )
        )
    assert all(r.status == "complete" for r in results)
    assert GlobalSlowItem.peak() == 2  # parallel, but never above the global cap


class LandedThenOverloadItem(FakeUploadItem):
    """Records the file remotely, then raises overload (PUT hit 100%,
    commit/queue step failed) — the library used to re-upload it blindly."""

    def __init__(self, identifier):
        super().__init__(identifier)
        self.calls: list[str] = []
        self._failed_once = False

    def upload(self, files, metadata, **kwargs):
        self.exists = True
        self.metadata.update(metadata)
        for name in files:
            path = Path(name)
            self.calls.append(path.name)
            self.files[path.name] = SimpleNamespace(name=path.name, size=path.stat().st_size)
        if not self._failed_once:
            self._failed_once = True
            raise RuntimeError(
                "error uploading video.mp4: Please reduce your request rate. "
                "- total_tasks_queued exceeds global_limit"
            )
        return [SimpleNamespace(status_code=200) for _ in files]


class LaggyListingItem(FakeUploadItem):
    """First remote listing is empty (S3 commit lag); later listings show
    the files. The pre-upload landed-check must skip every file."""

    def __init__(self, identifier):
        super().__init__(identifier)
        self.listings = 0
        self.upload_calls = 0

    def get_files(self):
        self.listings += 1
        if self.listings == 1:
            return []
        return list(self.files.values())

    def upload(self, files, metadata, **kwargs):
        self.upload_calls += 1
        return super().upload(files, metadata, **kwargs)


def test_laggy_listing_files_skipped_before_upload(app_config, logger, tmp_path) -> None:
    bundle = _bundle_for(tmp_path)
    fake = LaggyListingItem(bundle.identifier)
    fake.exists = True
    fake.metadata = {"youtube_id": "AbC_-123xyZ", "identifier": bundle.identifier}
    for artifact in bundle.artifacts:
        fake.files[artifact.remote_name] = SimpleNamespace(
            name=artifact.remote_name, size=artifact.size
        )
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    client._download_remote_file = lambda identifier, name, max_bytes: (
        tmp_path / name
    ).read_bytes()
    result = client.archive_bundle(bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"})
    assert result.status == "complete"
    assert fake.upload_calls == 0  # nothing re-sent once listings caught up


class TransientFailItem(FakeUploadItem):
    def __init__(self, identifier):
        super().__init__(identifier)
        self.calls: list[str] = []

    def upload(self, files, metadata, **kwargs):
        for name in files:
            self.calls.append(Path(name).name)
        if len(self.calls) == 1:
            raise RuntimeError("temporary socket hiccup")
        self.exists = True
        self.metadata.update(metadata)
        for name in files:
            path = Path(name)
            self.files[path.name] = SimpleNamespace(name=path.name, size=path.stat().st_size)
        return [SimpleNamespace(status_code=200) for _ in files]


class LaggingListingItem(FakeUploadItem):
    """Uploads succeed but the remote listing never shows the files."""

    def get_files(self):
        return []


def test_archive_bundle_defers_when_listing_lags(app_config, logger, tmp_path) -> None:
    from dataclasses import replace

    bundle = _bundle_for(tmp_path)
    fake = LaggingListingItem(bundle.identifier)
    client = ArchiveOrgClient(
        replace(app_config, verify_poll_seconds=0),
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    with pytest.raises(RemoteIndexingPendingError):
        client.archive_bundle(bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"})
    assert len(fake.files) == len(bundle.artifacts)  # files were sent; only listing lags


def test_finish_prepared_bundle_completes(app_config, logger, tmp_path) -> None:
    bundle = _bundle_for(tmp_path)
    fake = FakeUploadItem(bundle.identifier)
    fake.exists = True
    fake.metadata = {
        "youtube_id": "AbC_-123xyZ",
        "identifier": bundle.identifier,
        "archive_status": "uploading",
    }
    for artifact in bundle.artifacts:
        fake.files[artifact.remote_name] = SimpleNamespace(
            name=artifact.remote_name, size=artifact.size
        )
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    client._download_remote_file = lambda identifier, name, max_bytes: (
        tmp_path / name
    ).read_bytes()
    result = client.finish_prepared_bundle(
        bundle, {"youtube_id": "AbC_-123xyZ", "title": "A title"}
    )
    assert result.status == "complete"
    assert result.uploaded_files == 0  # verify-only pass sent nothing
    assert fake.derived
    assert fake.metadata["archive_status"] == "complete"


def test_archive_bundle_uploads_and_marks_complete(app_config, logger, tmp_path) -> None:
    payload = tmp_path / "video.mp4"
    payload.write_bytes(b"payload")
    checksum_path = tmp_path / "SHA256SUMS"
    checksum_path.write_text(f"{sha256_file(payload)}  video.mp4\n", encoding="utf-8")
    manifest_path = tmp_path / "archive-manifest.json"
    manifest_path.write_text("{}", encoding="utf-8")
    payload_artifact = Artifact(
        payload, "video.mp4", "video", sha256_file(payload), payload.stat().st_size, "video"
    )
    checksum_artifact = Artifact(
        checksum_path,
        "SHA256SUMS",
        "checksums",
        sha256_file(checksum_path),
        checksum_path.stat().st_size,
        "checksums",
    )
    manifest_artifact = Artifact(
        manifest_path,
        "archive-manifest.json",
        "manifest",
        sha256_file(manifest_path),
        manifest_path.stat().st_size,
        "manifest",
    )
    bundle = SimpleNamespace(
        video_id="AbC_-123xyZ",
        identifier="theplainbagel-AbC_-123xyZ",
        total_size=sum(
            item.size for item in (payload_artifact, checksum_artifact, manifest_artifact)
        ),
        artifacts=(payload_artifact, checksum_artifact, manifest_artifact),
        checksum_artifact=checksum_artifact,
        manifest_artifact=manifest_artifact,
    )
    fake = FakeUploadItem(bundle.identifier)
    client = ArchiveOrgClient(
        app_config,
        ArchiveCredentials("access123", "secret123"),
        logger,
    )
    client._get_item = lambda *args, **kwargs: fake
    client._download_remote_file = lambda identifier, name, max_bytes: (
        tmp_path / name
    ).read_bytes()
    result = client.archive_bundle(
        bundle,
        {"youtube_id": "AbC_-123xyZ", "title": "A title"},
    )
    assert result.status == "complete"
    assert result.uploaded_files == 3
    assert result.remote_files == 3
    assert fake.derived
    assert fake.metadata["archive_status"] == "complete"
    assert fake.metadata["archive_manifest_sha256"] == manifest_artifact.sha256
    assert fake.metadata["archive_checksums_sha256"] == checksum_artifact.sha256
    assert fake.metadata["archive_file_count"] == "3"
