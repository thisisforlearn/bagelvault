# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import hashlib
import logging
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest

from bagelvault.artifacts import Artifact
from bagelvault.cli import build_parser
from bagelvault.config import load_config
from bagelvault.errors import ArchiveOverloadedError, ConfigError, UploadError
from bagelvault.huggingface import HuggingFaceClient
from bagelvault.runner import ArchiverRunner, RunReport
from bagelvault.state import STATUS_DOWNLOADED, DiscoveredVideo, StateStore
from bagelvault.utils import sha256_file

REPO = "neko-i-am-a-cat/theplainbagel-archive"


class FakeHfApi:
    def __init__(self):
        self.store: dict[str, tuple[int, str]] = {}  # path -> (size, sha256)
        self.uploads: list[str] = []
        self.created: list[tuple] = []
        self.fail_after_store_once = False

    def create_repo(self, repo_id, repo_type=None, private=False, exist_ok=False):
        self.created.append((repo_id, repo_type, private, exist_ok))
        return SimpleNamespace(id=repo_id)

    def get_paths_info(self, repo_id, paths=None, repo_type=None, **kwargs):
        result = []
        for path in paths or []:
            if path in self.store:
                size, sha = self.store[path]
                result.append(
                    SimpleNamespace(path=path, size=size, lfs=SimpleNamespace(sha256=sha))
                )
        return result

    def upload_file(self, path_or_fileobj=None, path_in_repo=None, **kwargs):
        self.uploads.append(path_in_repo)
        if isinstance(path_or_fileobj, BytesIO):
            data = path_or_fileobj.getvalue()
        else:
            data = Path(str(path_or_fileobj)).read_bytes()
        self.store[path_in_repo] = (len(data), hashlib.sha256(data).hexdigest())
        if self.fail_after_store_once and path_in_repo.endswith("video-720p-h264.mp4"):
            self.fail_after_store_once = False
            raise RuntimeError("429 Too Many Requests")
        return SimpleNamespace(oid="x")


def _hf_config(app_config):
    return replace(app_config, huggingface_repo_id=REPO, huggingface_enabled=True)


def _bundle(tmp_path):
    payload = tmp_path / "video-720p-h264.mp4"
    payload.write_bytes(b"payload")
    checksum_path = tmp_path / "SHA256SUMS"
    checksum_path.write_text(f"{sha256_file(payload)}  video-720p-h264.mp4\n", encoding="utf-8")
    manifest_path = tmp_path / "archive-manifest.json"
    manifest_path.write_text("{}", encoding="utf-8")
    artifacts = (
        Artifact(
            payload,
            "video-720p-h264.mp4",
            "video",
            sha256_file(payload),
            payload.stat().st_size,
            "video",
        ),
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
        video_id="AbC_-123xyZ",
        identifier="theplainbagel-AbC_-123xyZ",
        artifacts=artifacts,
        total_size=sum(a.size for a in artifacts),
    )


def test_sync_uploads_missing_and_writes_card(app_config, logger, tmp_path) -> None:
    api = FakeHfApi()
    client = HuggingFaceClient(_hf_config(app_config), logger, api=api)
    bundle = _bundle(tmp_path)
    sent = client.sync_bundle(bundle)
    assert sent == len(bundle.artifacts)
    assert api.created and api.created[0][0] == REPO
    # Dataset card written once.
    assert "README.md" in api.store
    # Second pass: card and every file exist -> nothing re-sent.
    uploads_before = list(api.uploads)
    client.sync_bundle(bundle)
    assert api.uploads == uploads_before


def test_dataset_card_text_forbids_ai_training(app_config) -> None:
    from bagelvault.huggingface import dataset_card_text

    text = dataset_card_text(_hf_config(app_config))
    assert "ai training" in text.lower()
    assert "no person" in text.lower()
    assert "do not use" in text.lower()


def test_sync_skips_landed_sha_match(app_config, logger, tmp_path) -> None:
    api = FakeHfApi()
    bundle = _bundle(tmp_path)
    first = bundle.artifacts[0]
    api.store[f"{bundle.identifier}/{first.remote_name}"] = (first.size, first.sha256)
    client = HuggingFaceClient(_hf_config(app_config), logger, api=api)
    sent = client.sync_bundle(bundle)
    assert sent == len(bundle.artifacts) - 1
    assert f"{bundle.identifier}/{first.remote_name}" not in api.uploads


def test_landed_after_error_not_resent(app_config, logger, tmp_path) -> None:
    api = FakeHfApi()
    api.fail_after_store_once = True
    client = HuggingFaceClient(_hf_config(app_config), logger, api=api)
    bundle = _bundle(tmp_path)
    sent = client.sync_bundle(bundle)
    assert sent == len(bundle.artifacts)
    first_path = f"{bundle.identifier}/{bundle.artifacts[0].remote_name}"
    assert api.uploads.count(first_path) == 1


def test_rate_limit_not_landed_raises_overloaded(app_config, logger, tmp_path) -> None:
    api = FakeHfApi()

    def _boom(**kwargs):
        raise RuntimeError("429 Too Many Requests")

    api.upload_file = _boom
    client = HuggingFaceClient(_hf_config(app_config), logger, api=api)
    with pytest.raises(ArchiveOverloadedError):
        client.sync_bundle(_bundle(tmp_path))


def test_config_requires_repo_id_when_enabled(tmp_path) -> None:
    from test_config import ROOT

    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace("huggingface_enabled = false", "huggingface_enabled = true")
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigError, match="huggingface_repo_id"):
        load_config(path)


def test_config_rejects_bad_repo_id(tmp_path) -> None:
    from test_config import ROOT

    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace('huggingface_repo_id = ""', 'huggingface_repo_id = "no-slash"')
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigError, match="huggingface_repo_id"):
        load_config(path)


def test_cli_upload_hf_parser() -> None:
    args = build_parser().parse_args(["upload-hf", "--batch", "2", "--only-id", "AbC_-123xyZ"])
    assert args.command == "upload-hf"
    assert args.batch == 2
    assert args.only_id == ["AbC_-123xyZ"]


class _StubHf:
    repo_id = REPO

    def __init__(self, fail=False):
        self.synced: list[str] = []
        self.fail = fail

    def sync_bundle(self, bundle):
        self.synced.append(bundle.identifier)
        if self.fail:
            raise UploadError("boom")
        return 1


def _hf_runner_setup(app_config, tmp_path, monkeypatch, fail=False):
    runner = ArchiverRunner(app_config, logging.getLogger("test"))
    store = StateStore(tmp_path / "state.sqlite3")
    store.open()
    store.upsert_many([DiscoveredVideo("AbC_-123xyZ", "u", "A")])
    store.set_status("AbC_-123xyZ", STATUS_DOWNLOADED)
    artifact = SimpleNamespace(remote_name="video.mp4")
    fake_bundle = SimpleNamespace(
        identifier="theplainbagel-AbC_-123xyZ", artifacts=(artifact,), video_id="AbC_-123xyZ"
    )
    monkeypatch.setattr(
        runner,
        "_fetch_video_info",
        lambda *a, **k: {"id": "AbC_-123xyZ", "title": "A", "duration": 1},
    )
    monkeypatch.setattr(
        "bagelvault.runner.build_archive_plan",
        lambda info: SimpleNamespace(warnings=(), renditions=(), master=None),
    )
    monkeypatch.setattr(runner.builder, "build", lambda *a, **k: fake_bundle)
    stub = _StubHf(fail=fail)
    return runner, store, stub


def test_hf_only_mode_restores_status_and_refunds(app_config, tmp_path, monkeypatch) -> None:
    runner, store, stub = _hf_runner_setup(app_config, tmp_path, monkeypatch)
    try:
        report = RunReport()
        runner._process_record(store, None, "AbC_-123xyZ", report, hf_client=stub)
        record = store.get("AbC_-123xyZ")
        assert stub.synced == ["theplainbagel-AbC_-123xyZ"]
        assert report.downloaded == 1
        assert report.failed == 0
        assert record.status == STATUS_DOWNLOADED  # IA state untouched
        assert record.attempts == 0
    finally:
        store.close()


def test_hf_failure_restores_status(app_config, tmp_path, monkeypatch) -> None:
    runner, store, stub = _hf_runner_setup(app_config, tmp_path, monkeypatch, fail=True)
    try:
        report = RunReport()
        runner._process_record(store, None, "AbC_-123xyZ", report, hf_client=stub)
        record = store.get("AbC_-123xyZ")
        assert report.failed == 1
        assert record.status == STATUS_DOWNLOADED
        assert record.attempts == 0
    finally:
        store.close()
