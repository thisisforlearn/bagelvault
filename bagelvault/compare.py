# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal
"""Three-way comparison: YouTube channel, local folder, archive.org."""

from __future__ import annotations

import csv
import hashlib
import io
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

from .config import AppConfig
from .metadata import make_item_identifier
from .net import progress
from .state import (
    STATUS_COMPLETE,
    STATUS_DOWNLOADED,
    STATUS_PENDING,
    STATUS_UNAVAILABLE,
    StateStore,
    VideoRecord,
)
from .utils import atomic_write_text

_HASH_CACHE: dict[tuple[str, int, int], tuple[str, str]] = {}


def _hashes(path: Path) -> tuple[str, str]:
    """(sha256, sha1) in a single streaming pass, cached by path+stat so
    repeated compare cycles do not re-read unchanged files twice."""
    stat = path.stat()
    key = (str(path), stat.st_size, stat.st_mtime_ns)
    cached = _HASH_CACHE.get(key)
    if cached is not None:
        return cached
    sha256 = hashlib.sha256()
    sha1 = hashlib.sha1()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            sha256.update(chunk)
            sha1.update(chunk)
    result = (sha256.hexdigest(), sha1.hexdigest())
    if len(_HASH_CACHE) > 4096:
        _HASH_CACHE.clear()
    _HASH_CACHE[key] = result
    return result


def _sha1(path: Path) -> str:
    return _hashes(path)[1]


def _first(value: Any) -> str | None:
    """IA metadata fields may be a string or a list of strings."""
    if isinstance(value, list):
        return str(value[0]) if value else None
    return str(value) if value is not None else None


def check_local(bundle: Path) -> tuple[str, list[str]]:
    """Return (none|ok|corrupt, bad file names) using SHA256SUMS."""
    sums = bundle / "SHA256SUMS"
    if not sums.is_file():
        return "none", []
    root = bundle.resolve()
    bad = []
    for line in sums.read_text(encoding="utf-8").splitlines():
        expected, _, name = line.partition("  ")
        name = name.strip()
        if not name:
            continue
        path = (bundle / name).resolve()
        if root not in path.parents and path != root:
            bad.append(name)  # path escapes the bundle (tampered SHA256SUMS)
            continue
        if not path.is_file() or _hashes(path)[0] != expected.strip():
            bad.append(name)
    return ("corrupt" if bad else "ok"), bad


def fetch_remote(identifier: str) -> dict | None:
    """Public item metadata, {} if absent (HTTP 404), None if unchecked."""
    try:
        response = requests.get(f"https://archive.org/metadata/{identifier}", timeout=60)
        if response.status_code == 404:
            return {}
        response.raise_for_status()
        payload = response.json()
    except (requests.RequestException, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def classify_remote(payload: dict | None, video_id: str, bundle: Path, local: str) -> str:
    """unknown|missing|removed|collision|incomplete|different|live"""
    if payload is None:
        return "unknown"
    if payload.get("is_dark"):
        return "removed"
    metadata = payload.get("metadata")
    if not metadata:
        return "missing"
    if _first(metadata.get("youtube_id")) != video_id:
        return "collision"
    if _first(metadata.get("archive_status")) != "complete":
        return "incomplete"
    if not payload.get("files"):
        return "incomplete"  # metadata claims complete but there are no files
    if local == "none" and bundle.is_dir() and any(p.is_file() for p in bundle.iterdir()):
        # Partial local bundle with no SHA256SUMS to verify against: do not
        # let metadata alone certify completeness.
        return "incomplete"
    if local == "ok":
        remote = {f.get("name"): f.get("sha1") for f in payload.get("files", [])}
        for path in bundle.iterdir():
            # hidden files are temporaries
            temporary = path.name.startswith(".")
            if path.is_file() and not temporary and remote.get(path.name) != _sha1(path):
                return "different"
    return "live"


def _old_enough(record: VideoRecord) -> bool:
    if not record.completed_at:
        return True
    try:
        done = datetime.fromisoformat(record.completed_at)
    except ValueError:
        return True
    if done.tzinfo is None:
        done = done.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc) - done > timedelta(days=1)


def _quarantine_bad_files(bundle: Path, bad: list[str]) -> None:
    """Move only the mismatching files aside. Never delete a whole video
    workdir on a hash verdict."""
    root = bundle.resolve()
    for name in bad:
        path = (bundle / name).resolve()
        if root not in path.parents or not path.is_file():
            continue
        target = path.with_name(path.name + ".bad")
        counter = 1
        while target.exists():
            counter += 1
            target = path.with_name(f"{path.name}.bad{counter}")
        path.replace(target)


def compare(config: AppConfig, store: StateStore, logger: logging.Logger) -> list[dict]:
    records = store.list_all()

    def inspect(record: VideoRecord):
        try:
            identifier = make_item_identifier(config, record.video_id)
            bundle = config.downloads_dir / record.video_id / "bundle"
            local, bad = check_local(bundle)
            remote = classify_remote(fetch_remote(identifier), record.video_id, bundle, local)
            return record, identifier, local, bad, remote
        except Exception as exc:  # one bad record must not abort the comparison
            logger.warning("%s: comparison failed: %s", record.video_id, exc)
            return record, record.item_id or "", "error", [str(exc)], "unknown"

    def _apply(
        record: VideoRecord, identifier: str, local: str, bad: list[str], remote: str
    ) -> None:
        # Database writes stay on the calling (main) thread.
        if local == "corrupt":
            bundle = config.downloads_dir / record.video_id / "bundle"
            _quarantine_bad_files(bundle, bad)
            if record.status != STATUS_COMPLETE or remote != "live":
                store.set_status(record.video_id, STATUS_PENDING, error="Local file was corrupt")
            logger.warning(
                "%s: corrupt %s quarantined, will be downloaded again",
                record.video_id,
                ", ".join(bad),
            )
        elif remote == "live":
            if record.status != STATUS_COMPLETE:
                store.mark_complete(record.video_id, identifier)
        elif remote == "removed":
            store.set_status(record.video_id, STATUS_UNAVAILABLE, error="Removed from archive.org")
        elif remote in ("missing", "incomplete"):
            # "different" is only reported; a just-uploaded item may lag behind
            if local == "ok" and (record.status != STATUS_COMPLETE or _old_enough(record)):
                store.set_status(record.video_id, STATUS_DOWNLOADED)
            elif record.status == STATUS_COMPLETE and _old_enough(record):
                store.set_status(record.video_id, STATUS_PENDING)

    rows = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        for number, result in enumerate(pool.map(inspect, records), 1):
            record, identifier, local, bad, remote = result
            progress("Comparing", number, len(records), logger)
            try:
                _apply(record, identifier, local, bad, remote)
            except Exception as exc:  # one bad record's writes must not lose the CSV
                logger.warning("%s: comparison action failed: %s", record.video_id, exc)
            rows.append(
                {
                    "video_id": record.video_id,
                    "title": record.title,
                    "local": local,
                    "archive": remote,
                }
            )
    path = config.state_dir / "compare.csv"
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, ["video_id", "title", "local", "archive"])
    writer.writeheader()
    writer.writerows(rows)
    atomic_write_text(path, buffer.getvalue())
    logger.info("Comparison saved to %s", path)
    return rows
