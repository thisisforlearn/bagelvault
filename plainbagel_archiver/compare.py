# SPDX-License-Identifier: GPL-3.0-or-later
"""Three-way comparison: YouTube channel, local folder, archive.org."""

from __future__ import annotations

import csv
import hashlib
import logging
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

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
from .utils import sha256_file


def _sha1(path: Path) -> str:
    digest = hashlib.sha1()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check_local(bundle: Path) -> tuple[str, list[str]]:
    """Return (none|ok|corrupt, bad file names) using SHA256SUMS."""
    sums = bundle / "SHA256SUMS"
    if not sums.is_file():
        return "none", []
    bad = []
    for line in sums.read_text(encoding="utf-8").splitlines():
        expected, _, name = line.partition("  ")
        path = bundle / name
        if not path.is_file() or sha256_file(path) != expected:
            bad.append(name)
    return ("corrupt" if bad else "ok"), bad


def fetch_remote(identifier: str) -> dict | None:
    """Public item metadata, {} if absent, None if it could not be checked."""
    try:
        response = requests.get(f"https://archive.org/metadata/{identifier}", timeout=60)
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
    if metadata.get("youtube_id") != video_id:
        return "collision"
    if metadata.get("archive_status") != "complete":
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
    done = datetime.fromisoformat(record.completed_at)
    return datetime.now(timezone.utc) - done > timedelta(days=1)


def compare(config: AppConfig, store: StateStore, logger: logging.Logger) -> list[dict]:
    records = store.list_all()

    def inspect(record: VideoRecord):
        bundle = config.downloads_dir / record.video_id / "bundle"
        local, bad = check_local(bundle)
        identifier = make_item_identifier(config, record.video_id)
        remote = classify_remote(fetch_remote(identifier), record.video_id, bundle, local)
        return record, identifier, local, bad, remote

    rows = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        for number, result in enumerate(pool.map(inspect, records), 1):
            record, identifier, local, bad, remote = result
            progress("Comparing", number, len(records))
            # database writes stay on this thread
            if remote == "live":
                if record.status != STATUS_COMPLETE:
                    store.mark_complete(record.video_id, identifier)
            elif remote == "removed":
                store.set_status(
                    record.video_id, STATUS_UNAVAILABLE, error="Removed from archive.org"
                )
            elif local == "corrupt":
                shutil.rmtree(config.downloads_dir / record.video_id)
                store.set_status(record.video_id, STATUS_PENDING, error="Local file was corrupt")
                logger.warning("%s: corrupt %s, downloading again", record.video_id, ", ".join(bad))
            elif remote in ("missing", "incomplete"):
                # "different" is only reported; a just-uploaded item may lag behind
                if local == "ok" and (record.status != STATUS_COMPLETE or _old_enough(record)):
                    store.set_status(record.video_id, STATUS_DOWNLOADED)
                elif record.status == STATUS_COMPLETE and _old_enough(record):
                    store.set_status(record.video_id, STATUS_PENDING)
            rows.append(
                {
                    "video_id": record.video_id,
                    "title": record.title,
                    "local": local,
                    "archive": remote,
                }
            )
    path = config.state_dir / "compare.csv"
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, ["video_id", "title", "local", "archive"])
        writer.writeheader()
        writer.writerows(rows)
    logger.info("Comparison saved to %s", path)
    return rows
