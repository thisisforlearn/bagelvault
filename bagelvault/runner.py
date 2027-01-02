# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import json
import logging
import math
import os
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .archive_org import ARCHIVE_OVERLOADED_HELP, ArchiveOrgClient, collection_exists
from .artifacts import (
    BundleBuilder,
    build_item_metadata_for_bundle,
    remove_video_workdir,
)
from .backup import backup_state
from .compare import compare
from .config import AppConfig, load_credentials
from .dashboard import UploadProgress, upload_dashboard
from .errors import (
    ArchiveOverloadedError,
    ArchiverError,
    EnumerationError,
    ItemCollisionError,
    LockError,
    RemoteIndexingPendingError,
    UploadVerificationError,
    VideoLiveError,
    VideoUnavailableError,
    VideoUpcomingError,
    YouTubeBlockedError,
)
from .formats import build_archive_plan
from .huggingface import HuggingFaceClient
from .metadata import make_item_identifier
from .net import check_hosts, is_online, keep_awake, progress, wait_for_internet
from .state import (
    STATUS_AWAITING_VERIFY,
    STATUS_COMPLETE,
    STATUS_DOWNLOADED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    STATUS_LIVE,
    STATUS_PENDING,
    STATUS_PREPARED,
    STATUS_UNAVAILABLE,
    STATUS_UPCOMING,
    STATUS_UPLOADING,
    DiscoveredVideo,
    StateStore,
)
from .utils import (
    atomic_write_text,
    disk_free_gib,
    human_bytes,
    utc_iso,
)
from .youtube import BLOCKED_HELP, AuxiliaryFiles, ChannelSnapshot, YtDlpClient

OVERLOAD_MAX_RETRIES = 4
OVERLOAD_BASE_SECONDS = 60
OVERLOAD_MAX_SECONDS = 300

SUSPECT_STATUSES = {
    STATUS_PREPARED,
    STATUS_UPLOADING,
    STATUS_INTERRUPTED,
    STATUS_FAILED,
}


@dataclass(frozen=True)
class RunOptions:
    discover: bool = True
    limit: int | None = None
    only_ids: tuple[str, ...] = ()
    reconcile: bool = False
    reuse_cached_info: bool = False
    force: bool = False


@dataclass
class RunReport:
    discovered: int = 0
    processed: int = 0
    completed: int = 0
    downloaded: int = 0
    skipped: int = 0
    failed: int = 0
    live: int = 0
    upcoming: int = 0
    unavailable: int = 0
    paused: bool = False
    session_exhausted: bool = False
    disk_low: bool = False
    blocked: bool = False
    overloaded: bool = False
    elapsed_seconds: float = 0.0
    errors: list[str] = field(default_factory=list)


@dataclass
class VerifyReport:
    checked: int = 0
    verified: int = 0
    failed: int = 0
    errors: list[str] = field(default_factory=list)


class RunLock:
    """OS file lock, so a crash or reboot never leaves a stale lock behind."""

    OFFSET = 1 << 30  # lock a byte far past the contents so they stay readable

    def __init__(self, path: Path):
        self.path = path
        self.handle = None

    def __enter__(self) -> RunLock:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle = self.path.open("a+", encoding="utf-8")
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(self.OFFSET)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise LockError(
                f"Another archiver process is running ({self.path}) — "
                "stop it first (Ctrl+C in its window, or `pause`), then retry"
            ) from None
        handle.seek(0)
        handle.truncate()
        json.dump({"pid": os.getpid(), "started_at": utc_iso()}, handle)
        handle.flush()
        self.handle = handle
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.handle is not None:
            self.handle.close()
            self.handle = None
        # Deliberately do NOT unlink: the OS lock (released on close) is the
        # mutual exclusion. Unlinking after close opens a race where two
        # processes can hold "the" lock on different inodes/files.


def _stable_captured_at(config: AppConfig, video_id: str) -> str:
    """Reuse the manifest timestamp from a previous attempt when present.

    metadata.json/manifest embed this timestamp; minting a fresh one per
    attempt made those files (and SHA256SUMS) differ on every resume,
    forcing pointless re-sends. Same video + same bundle = same bytes.
    """
    manifest = config.downloads_dir / video_id / "bundle" / "archive-manifest.json"
    try:
        existing = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return utc_iso()
    if isinstance(existing, dict):
        for key in ("generated_at", "captured_at"):
            value = existing.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return utc_iso()


def _fetch_or_cached_info(
    config: AppConfig,
    youtube: YtDlpClient,
    logger: logging.Logger,
    video_id: str,
    reuse_cached: bool,
    prior_status: str | None = None,
) -> dict[str, Any]:
    cached = config.downloads_dir / video_id / "bundle" / "source.info.json"
    # A bundle already built locally (downloaded/prepared) is resumed from
    # its cached metadata without contacting YouTube at all — stopping and
    # resuming an upload must never refetch (or re-plan) a finished bundle.
    if (
        prior_status in (STATUS_DOWNLOADED, STATUS_PREPARED, STATUS_AWAITING_VERIFY)
        and cached.exists()
    ):
        reuse_cached = True
    if not reuse_cached:
        return youtube.fetch_video_info(video_id)
    if not cached.exists():
        raise ArchiverError(
            f"No cached source.info.json for {video_id}; rerun without --reuse-info"
        )
    try:
        info = json.loads(cached.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ArchiverError(f"Cannot read cached source.info.json for {video_id}: {exc}") from exc
    if not isinstance(info, dict) or str(info.get("id") or "") != video_id:
        raise ArchiverError(f"Cached source.info.json for {video_id} is missing or mismatched")
    logger.info("Reusing cached yt-dlp metadata for %s (YouTube not contacted)", video_id)
    return info


class ArchiverRunner:
    def __init__(self, config: AppConfig, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self._hf_lock = threading.Lock()  # HfApi calls are serialized across workers
        self._progress: UploadProgress | None = None
        self._completed_ids: list[str] = []  # this run, for the checksum sweep
        self._defer_cleanup = False  # local files stay until the sweep passes
        self.youtube = YtDlpClient(config, logger)
        self.builder = BundleBuilder(config, self.youtube, logger)

    def run(self, options: RunOptions | None = None) -> RunReport:
        options = options or RunOptions()
        if options.limit is not None and options.limit < 1:
            raise ArchiverError("batch/limit must be at least 1")
        if not self.config.permission_acknowledged:
            raise ArchiverError(
                "The creator's written permission has not been acknowledged in the config"
            )
        credentials = load_credentials(required=True)
        assert credentials is not None
        client = ArchiveOrgClient(self.config, credentials, self.logger)
        client.journal_dir = self.config.state_dir / "upload-journal"
        client.use_direct_put = True
        client.progress_bars = self.config.upload_max_concurrency <= 1
        hf_client = None  # HF is separate-only via the upload-hf command
        self._defer_cleanup = True  # locals deleted only after the checksum sweep
        self._backup_quiet()
        keep_awake()
        report = RunReport()
        started = time.monotonic()
        deadline = started + self.config.session_minutes * 60

        self.config.work_dir.mkdir(parents=True, exist_ok=True)
        self.config.state_dir.mkdir(parents=True, exist_ok=True)
        with RunLock(self.config.lock_path), StateStore(self.config.database_path) as store:
            stale = store.reset_stale()
            if stale:
                self.logger.warning("Reset %d stale in-progress records", stale)
            if options.discover and not self._wait_online(report, deadline):
                self._save_discovery_report(store, report)
                report.elapsed_seconds = time.monotonic() - started
                return report
            if options.discover:
                try:
                    self._discover(store, report)
                except YouTubeBlockedError:
                    report.blocked = True
                    self.logger.error(BLOCKED_HELP)
                except EnumerationError as exc:
                    if not store.list_all():
                        raise
                    self.logger.warning(
                        "Channel discovery failed; continuing with existing state: %s",
                        exc,
                    )
            if report.blocked and options.reuse_cached_info:
                # Cached-info rebuilds/uploads need no YouTube contact for
                # already-prepared bundles; per-format blocks still stop us.
                self.logger.warning(
                    "Discovery blocked, but --reuse-info set; continuing with cached info"
                )
                report.blocked = False
            if report.blocked:
                self._save_discovery_report(store, report)
                report.elapsed_seconds = time.monotonic() - started
                return report
            if not self._wait_online(report, deadline):
                self._save_discovery_report(store, report)
                report.elapsed_seconds = time.monotonic() - started
                return report
            if not collection_exists(self.config.collection):
                raise ArchiverError(
                    f"archive.org collection {self.config.collection!r} does not exist "
                    "or is not a collection"
                )
            records = store.candidates(
                max_attempts=self.config.max_attempts,
                only_ids=options.only_ids or None,
            )
            if options.limit is not None:
                records = records[: options.limit]
            self.logger.info(
                "Starting session: %d candidate video(s), %.0f minute budget, %s free",
                len(records),
                self.config.session_minutes,
                human_bytes(disk_free_gib(self.config.downloads_dir) * 1024**3),
            )
            tracker = UploadProgress()
            for record in records:
                tracker.register(record.video_id)
            self._progress = tracker
            client.file_progress_hook = tracker.on_event
            client.progress_bars = False
            self.youtube.download_progress_hook = tracker.download_progress
            dashboard_stack = ExitStack()
            dashboard_stack.enter_context(
                upload_dashboard(tracker, self.logger, lambda: client._upload_limiter.current())
            )
            try:
                if self.config.run_download_lookahead > 0:
                    self._run_pipeline_loop(
                        store, client, hf_client, records, report, options, deadline
                    )
                else:
                    for number, record in enumerate(records, 1):
                        if self._pause_requested():
                            report.paused = True
                            self.logger.warning("Pause marker found; stopping after current item")
                            break
                        if time.monotonic() >= deadline:
                            report.session_exhausted = True
                            self.logger.warning("Session time budget exhausted")
                            break
                        if not self._wait_online(report, deadline):
                            break
                        if self._remote_complete_resilient(
                            client, record, options.reconcile, store, report, deadline
                        ):
                            self._progress_tick("Batch (run)", number, len(records))
                            continue
                        free_gib = disk_free_gib(self.config.downloads_dir)
                        if free_gib < self.config.min_free_gb:
                            report.disk_low = True
                            self.logger.error(
                                "Only %.1f GiB free; stopping before starting %s",
                                free_gib,
                                record.video_id,
                            )
                            break
                        report.processed += 1
                        self._resilient(
                            store,
                            client,
                            record.video_id,
                            report,
                            options.reuse_cached_info,
                            options.force,
                            deadline,
                            hf_client=hf_client,
                        )
                        self._progress_tick("Batch (run)", number, len(records))
                        if self._stop_if_blocked(report) or self._stop_if_overloaded(report):
                            break
                        if number < len(records) and not self._pace(report):
                            break
            finally:
                dashboard_stack.close()
                self._progress = None
                self.youtube.download_progress_hook = None
            self._verify_sweep(store, client, report)
            self._save_discovery_report(store, report)
            counts = store.counts()
            store.checkpoint()
        report.elapsed_seconds = time.monotonic() - started
        self.logger.info(
            "Session finished in %s: processed=%d complete=%d skipped=%d failed=%d live=%d "
            "upcoming=%d unavailable=%d paused=%s session_exhausted=%s blocked=%s overloaded=%s",
            _format_elapsed(report.elapsed_seconds),
            report.processed,
            report.completed,
            report.skipped,
            report.failed,
            report.live,
            report.upcoming,
            report.unavailable,
            report.paused,
            report.session_exhausted,
            report.blocked,
            report.overloaded,
        )
        self.logger.info("State counts: %s", counts)
        return report

    def download(self, options: RunOptions | None = None) -> RunReport:
        """Download and build many videos without uploading anything."""
        options = options or RunOptions()
        if options.limit is not None and options.limit < 1:
            raise ArchiverError("batch/limit must be at least 1")
        if not self.config.permission_acknowledged:
            raise ArchiverError(
                "The creator's written permission has not been acknowledged in the config"
            )
        keep_awake()
        self._backup_quiet()
        report = RunReport()
        started = time.monotonic()
        deadline = started + self.config.session_minutes * 60
        with RunLock(self.config.lock_path), StateStore(self.config.database_path) as store:
            store.reset_stale()
            if options.discover and not self._wait_online(report, deadline):
                report.elapsed_seconds = time.monotonic() - started
                return report
            if options.discover:
                try:
                    self._discover(store, report)
                except YouTubeBlockedError:
                    report.blocked = True
                    self.logger.error(BLOCKED_HELP)
                except EnumerationError as exc:
                    if not store.list_all():
                        raise
                    self.logger.warning("Discovery failed; using existing state: %s", exc)
            if report.blocked:
                self._save_discovery_report(store, report)
                report.elapsed_seconds = time.monotonic() - started
                return report
            records = [
                record
                for record in store.candidates(
                    max_attempts=self.config.max_attempts,
                    only_ids=options.only_ids or None,
                )
                if record.status != STATUS_DOWNLOADED
            ]
            if options.limit is not None:
                records = records[: options.limit]
            for number, record in enumerate(records, 1):
                if self._pause_requested():
                    report.paused = True
                    break
                if time.monotonic() >= deadline:
                    report.session_exhausted = True
                    break
                if not self._wait_online(report, deadline):
                    break
                if disk_free_gib(self.config.downloads_dir) < self.config.min_free_gb:
                    report.disk_low = True
                    self.logger.error("Disk is low; run `upload` to free space, then continue")
                    break
                self.logger.info("Download %d/%d", number, len(records))
                report.processed += 1
                self._resilient(store, None, record.video_id, report, deadline=deadline)
                progress("All downloads", number, len(records), self.logger)
                if self._stop_if_blocked(report) or self._stop_if_overloaded(report):
                    break
                if number < len(records) and not self._pace(report):
                    break
        report.elapsed_seconds = time.monotonic() - started
        return report

    def upload(self, options: RunOptions | None = None) -> RunReport:
        """Upload everything previously fetched by `download`."""
        options = options or RunOptions()
        if options.limit is not None and options.limit < 1:
            raise ArchiverError("batch/limit must be at least 1")
        if not self.config.permission_acknowledged:
            raise ArchiverError(
                "The creator's written permission has not been acknowledged in the config"
            )
        credentials = load_credentials(required=True)
        assert credentials is not None
        client = ArchiveOrgClient(self.config, credentials, self.logger)
        client.journal_dir = self.config.state_dir / "upload-journal"
        client.use_direct_put = True
        hf_client = None  # HF is separate-only via the upload-hf command
        self._defer_cleanup = True  # locals deleted only after the checksum sweep
        self._backup_quiet()
        keep_awake()
        report = RunReport()
        started = time.monotonic()
        deadline = started + self.config.session_minutes * 60
        with RunLock(self.config.lock_path), StateStore(self.config.database_path) as store:
            store.reset_stale()
            self._requeue_missing_bundles(store)
            wanted = set(options.only_ids)

            def _uploadable(record) -> bool:
                if record.status in (
                    STATUS_DOWNLOADED,
                    STATUS_PREPARED,
                    STATUS_AWAITING_VERIFY,
                ):
                    return True
                if record.status == STATUS_INTERRUPTED:
                    # Only interruptions that left a complete bundle behind.
                    bundle = self.config.downloads_dir / record.video_id / "bundle"
                    return (bundle / "source.info.json").is_file()
                return False

            records = [
                record
                for record in store.list_all()
                if _uploadable(record) and (not wanted or record.video_id in wanted)
            ]
            # Fresh uploads first; already-uploaded items awaiting remote
            # verification (prepared) are finalized after, so indexing lag
            # never blocks the next file upload.
            records.sort(
                key=lambda record: (
                    1 if record.status in (STATUS_PREPARED, STATUS_AWAITING_VERIFY) else 0
                )
            )
            if options.limit is not None:
                records = records[: options.limit]
            if not records:
                self.logger.warning("Nothing is waiting for upload; run `download` first")
                return report
            if not self._wait_online(report, deadline):
                report.elapsed_seconds = time.monotonic() - started
                return report
            if not collection_exists(self.config.collection):
                raise ArchiverError(f"Collection {self.config.collection!r} does not exist")
            workers = min(max(1, self.config.upload_item_parallelism), len(records))
            tracker = UploadProgress()
            for record in records:
                tracker.register(record.video_id)
            self._progress = tracker
            client.file_progress_hook = tracker.on_event
            client.progress_bars = False  # dashboard replaces library bars
            dashboard_stack = ExitStack()
            dashboard_stack.enter_context(
                upload_dashboard(tracker, self.logger, lambda: client._upload_limiter.current())
            )
            try:
                if workers > 1:
                    self._upload_parallel(
                        store, client, hf_client, records, report, options, deadline, workers
                    )
                else:
                    for number, record in enumerate(records, 1):
                        if self._pause_requested():
                            report.paused = True
                            break
                        if not self._wait_online(report, deadline):
                            break
                        self.logger.info("Upload %d/%d", number, len(records))
                        report.processed += 1
                        self._resilient(
                            store,
                            client,
                            record.video_id,
                            report,
                            True,
                            options.force,
                            deadline,
                            hf_client=hf_client,
                        )
                        self._progress_tick("All uploads", number, len(records))
                        if self._stop_if_blocked(report) or self._stop_if_overloaded(report):
                            break
                        self._requeue_retryable_failure(store, record.video_id)
            finally:
                dashboard_stack.close()
                self._progress = None
            self._verify_sweep(store, client, report)
        report.elapsed_seconds = time.monotonic() - started
        return report

    def _requeue_retryable_failure(self, store: StateStore, video_id: str) -> None:
        current = store.get(video_id)
        if current and current.status in (STATUS_FAILED, STATUS_INTERRUPTED):
            # Requeue only retryable failures with attempts left;
            # collisions/permanent failures stay FAILED.
            error_text = (current.last_error or "").lower()
            if current.attempts < self.config.max_attempts and "collision" not in error_text:
                self._safe_set_status(store, video_id, STATUS_DOWNLOADED, current.last_error)

    def _upload_parallel(
        self, store, client, hf_client, records, report, options, deadline, workers
    ) -> None:
        """Upload several items concurrently.

        Each worker uses its own RunReport (merged in the main thread);
        the shared StateStore is internally serialized, and total
        in-flight files across all workers stay bounded by the IA
        client's single global AIMD limiter. Blocked/overloaded/paused
        cancels queued items; running items finish their current step.
        """

        def _one(record) -> RunReport:
            local = RunReport()
            if self._pause_requested():
                local.paused = True
                return local
            if time.monotonic() >= deadline:
                local.session_exhausted = True
                return local
            if not self._wait_online(local, deadline):
                return local
            self.logger.info("Uploading %s", record.video_id)
            local.processed += 1
            self._resilient(
                store,
                client,
                record.video_id,
                local,
                True,
                options.force,
                deadline,
                hf_client=hf_client,
            )
            if not (local.blocked or local.overloaded):
                self._requeue_retryable_failure(store, record.video_id)
            return local

        def _merge(local: RunReport) -> None:
            for name in (
                "processed",
                "completed",
                "downloaded",
                "skipped",
                "failed",
                "live",
                "upcoming",
                "unavailable",
            ):
                setattr(report, name, getattr(report, name) + getattr(local, name))
            report.errors.extend(local.errors)
            report.paused = report.paused or local.paused
            report.blocked = report.blocked or local.blocked
            report.overloaded = report.overloaded or local.overloaded
            report.session_exhausted = report.session_exhausted or local.session_exhausted
            report.discovered += local.discovered

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_one, record) for record in records]
            for done, future in enumerate(as_completed(futures), 1):
                _merge(future.result())
                self._progress_tick("All uploads", done, len(records))
                if report.blocked or report.overloaded:
                    if report.blocked:
                        self.logger.error(BLOCKED_HELP)
                    else:
                        self.logger.error(ARCHIVE_OVERLOADED_HELP)
                    for other in futures:
                        other.cancel()
                    break
                if self._pause_requested():
                    report.paused = True
                    for other in futures:
                        other.cancel()
                    break

    def _download_one(self, store: StateStore, record, deadline: float | None) -> RunReport:
        """Download+build one item (pipeline worker; client=None path)."""
        local = RunReport()
        try:
            current = store.get(record.video_id)
            if current is not None and current.status == STATUS_COMPLETE:
                return local
            if self._pause_requested():
                local.paused = True
                return local
            if deadline is not None and time.monotonic() >= deadline:
                local.session_exhausted = True
                return local
            if disk_free_gib(self.config.downloads_dir) < self.config.min_free_gb:
                local.disk_low = True
                self.logger.error(
                    "Disk is low; stopping pipeline downloads (upload what you have, then continue)"
                )
                return local
            self._resilient(store, None, record.video_id, local, False, False, deadline)
        except Exception as exc:  # defensive: worker errors merge as failures
            local.failed += 1
            local.errors.append(f"{record.video_id}: {exc}")
            self.logger.exception("Pipeline download of %s failed unexpectedly", record.video_id)
        return local

    @staticmethod
    def _merge_download_report(report: RunReport, local: RunReport) -> None:
        # downloaded/processed/completed are counted by the upload phase;
        # failures and session flags merge from the download phase.
        for name in ("failed", "live", "upcoming", "unavailable"):
            setattr(report, name, getattr(report, name) + getattr(local, name))
        report.errors.extend(local.errors)
        report.paused = report.paused or local.paused
        report.blocked = report.blocked or local.blocked
        report.overloaded = report.overloaded or local.overloaded
        report.session_exhausted = report.session_exhausted or local.session_exhausted
        report.disk_low = report.disk_low or local.disk_low

    def _run_pipeline_loop(
        self, store, client, hf_client, records, report, options, deadline
    ) -> None:
        """Download/build upcoming items while the current one uploads.

        Downstream (YouTube) and upstream (archive.org) bandwidth are
        independent, so overlapping them is nearly free throughput.
        Bounded by run_download_lookahead: at most ~2 items' files on
        disk at once, and downloaded sources are deleted after upload
        exactly as in sequential mode (no extra SSD writes).
        """
        lookahead = max(1, self.config.run_download_lookahead)
        futures: dict[int, Future[RunReport]] = {}

        with ThreadPoolExecutor(
            max_workers=max(1, self.config.download_workers),
            thread_name_prefix="bagelvault-dl",
        ) as pool:

            def _submit(index: int) -> None:
                if 0 <= index < len(records) and index not in futures:
                    futures[index] = pool.submit(
                        self._download_one, store, records[index], deadline
                    )

            for index, record in enumerate(records):
                number = index + 1
                if self._pause_requested():
                    report.paused = True
                    self.logger.warning("Pause marker found; stopping after current item")
                    break
                if time.monotonic() >= deadline:
                    report.session_exhausted = True
                    self.logger.warning("Session time budget exhausted")
                    break
                if not self._wait_online(report, deadline):
                    break
                if self._remote_complete_resilient(
                    client, record, options.reconcile, store, report, deadline
                ):
                    pending = futures.pop(index, None)
                    if pending is not None:
                        pending.cancel()
                    self._progress_tick("Batch (run)", number, len(records))
                    continue
                free_gib = disk_free_gib(self.config.downloads_dir)
                if free_gib < self.config.min_free_gb:
                    report.disk_low = True
                    self.logger.error(
                        "Only %.1f GiB free; stopping before starting %s",
                        free_gib,
                        record.video_id,
                    )
                    break
                _submit(index)
                local = futures.pop(index).result()
                self._merge_download_report(report, local)
                skip_upload = bool(
                    local.blocked
                    or local.overloaded
                    or local.failed
                    or local.live
                    or local.upcoming
                    or local.unavailable
                    or local.disk_low
                )
                if not skip_upload:
                    for ahead in range(index + 1, min(len(records), index + 1 + lookahead)):
                        _submit(ahead)
                    self.logger.info("Download %d/%d ready; uploading", number, len(records))
                    report.processed += 1
                    self._resilient(
                        store,
                        client,
                        record.video_id,
                        report,
                        True,
                        options.force,
                        deadline,
                        hf_client=hf_client,
                    )
                self._progress_tick("Batch (run)", number, len(records))
                if self._stop_if_blocked(report) or self._stop_if_overloaded(report):
                    break
                if report.disk_low:
                    break
                if number < len(records) and not self._pace(report):
                    break
            for pending in futures.values():
                pending.cancel()

    def _verify_sweep(self, store: StateStore, client, report: RunReport) -> None:
        """Checksum-verify items completed this run (deferred from the
        upload path). Definite mismatches downgrade to downloaded for
        repair on the next run; lag/transient errors stay complete and
        are left for a later manual `verify`."""
        ids = list(self._completed_ids)
        self._completed_ids = []
        if not ids or client is None:
            self._defer_cleanup = False
            return
        self.logger.info("Verifying %d completed item(s) (checksum sweep)...", len(ids))

        def _check(video_id: str):
            identifier = make_item_identifier(self.config, video_id)
            try:
                client.verify_remote_item(identifier, video_id, wait_timeout=600)
                return video_id, None
            except RemoteIndexingPendingError as exc:
                return video_id, ("pending", str(exc))
            except UploadVerificationError as exc:
                message = str(exc)
                settling = (
                    "Could not download remote",
                    "is not marked complete",
                    "has no stored manifest hash",
                    "does not exist",
                )
                kind = "pending" if any(s in message for s in settling) else "bad"
                return video_id, (kind, message)
            except Exception as exc:  # transient sweep errors never downgrade
                return video_id, ("pending", str(exc))

        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="bagelvault-verify") as pool:
            for video_id, outcome in pool.map(_check, ids):
                if outcome is None:
                    continue
                kind, message = outcome
                if kind == "bad":
                    # Atomic complete->downloaded consuming one attempt, so
                    # repair cycles are bounded by max_attempts.
                    if store.downgrade_completed(
                        video_id, f"Verification sweep failed, will repair: {message}"
                    ):
                        report.completed = max(0, report.completed - 1)
                        report.failed += 1
                        report.errors.append(f"{video_id}: verification sweep: {message}")
                        self._track_phase(video_id, "failed")
                    self.logger.error(
                        "Verification sweep failed for %s (queued for repair): %s",
                        video_id,
                        message,
                    )
                else:
                    self.logger.warning(
                        "Verification sweep deferred for %s (still settling): %s",
                        video_id,
                        message,
                    )
        # Deferred cleanup: only now (post-sweep) may locals be deleted.
        # Downgraded items keep their files for repair without re-download.
        self._defer_cleanup = False
        for video_id in ids:
            current = store.get(video_id)
            if current is not None and current.status == STATUS_COMPLETE:
                self._do_cleanup(video_id)

    def _backup_quiet(self) -> None:
        """Best-effort state backup; never blocks a run on backup failure."""
        try:
            backup_state(self.config, self.logger)
        except Exception:
            self.logger.warning("State backup failed; continuing", exc_info=True)

    def _make_hf_client(self) -> HuggingFaceClient | None:
        if not self.config.huggingface_enabled:
            return None
        return HuggingFaceClient(self.config, self.logger)

    def hf_upload(self, options: RunOptions | None = None) -> RunReport:
        """Upload downloaded bundles to Hugging Face only (IA state untouched)."""
        options = options or RunOptions()
        if options.limit is not None and options.limit < 1:
            raise ArchiverError("batch/limit must be at least 1")
        if not self.config.permission_acknowledged:
            raise ArchiverError(
                "The creator's written permission has not been acknowledged in the config"
            )
        if not self.config.huggingface_repo_id:
            raise ArchiverError(
                "huggingface_repo_id is not set in the config "
                "(format: owner/dataset-name, e.g. neko-i-am-a-cat/theplainbagel-archive)"
            )
        hf_client = HuggingFaceClient(self.config, self.logger)
        self._backup_quiet()
        keep_awake()
        report = RunReport()
        started = time.monotonic()
        deadline = started + self.config.session_minutes * 60
        with RunLock(self.config.lock_path), StateStore(self.config.database_path) as store:
            store.reset_stale()
            self._requeue_missing_bundles(store)
            wanted = set(options.only_ids)

            def _uploadable(record) -> bool:
                if record.status in (
                    STATUS_DOWNLOADED,
                    STATUS_PREPARED,
                    STATUS_AWAITING_VERIFY,
                ):
                    return True
                if record.status == STATUS_INTERRUPTED:
                    bundle = self.config.downloads_dir / record.video_id / "bundle"
                    return (bundle / "source.info.json").is_file()
                return False

            records = [
                record
                for record in store.list_all()
                if _uploadable(record) and (not wanted or record.video_id in wanted)
            ]
            if options.limit is not None:
                records = records[: options.limit]
            if not records:
                self.logger.warning(
                    "Nothing is waiting for Hugging Face upload; run `download` first"
                )
                return report
            if not self._wait_online(report, deadline):
                report.elapsed_seconds = time.monotonic() - started
                return report
            for number, record in enumerate(records, 1):
                if self._pause_requested():
                    report.paused = True
                    break
                if not self._wait_online(report, deadline):
                    break
                self.logger.info("HF upload %d/%d", number, len(records))
                report.processed += 1
                self._resilient(
                    store,
                    None,
                    record.video_id,
                    report,
                    True,
                    False,
                    deadline,
                    hf_client=hf_client,
                )
                progress("All HF uploads", number, len(records), self.logger)
                if self._stop_if_blocked(report) or self._stop_if_overloaded(report):
                    break
        report.elapsed_seconds = time.monotonic() - started
        return report

    def _requeue_missing_bundles(self, store: StateStore) -> None:
        """A `downloaded` record whose local bundle vanished (manual
        cleanup, partial delete after a kill) can never upload; send it
        back to pending so download rebuilds it instead of wedging."""
        for record in store.list_all():
            if record.status != STATUS_DOWNLOADED:
                continue
            bundle_info = (
                self.config.downloads_dir / record.video_id / "bundle" / "source.info.json"
            )
            if not bundle_info.is_file():
                self.logger.warning(
                    "Downloaded record %s has no local bundle; requeueing for download",
                    record.video_id,
                )
                store.set_status(
                    record.video_id,
                    STATUS_PENDING,
                    error="Local bundle missing; requeued for download",
                )

    def _outage_now(self, task_host: str = "www.youtube.com") -> bool:
        """True if the health quorum is down OR the phase-relevant task host
        (YouTube for downloads, archive.org for uploads) is unreachable."""
        if not is_online():
            return True
        task = check_hosts(((task_host, 443),))
        return not any(task.values())

    def _resilient(
        self,
        store: StateStore,
        client: ArchiveOrgClient | None,
        video_id: str,
        report: RunReport,
        reuse: bool = False,
        force: bool = False,
        deadline: float | None = None,
        hf_client: HuggingFaceClient | None = None,
    ) -> None:
        """Process one video; a failure caused by an outage is retried, not counted.

        Retries are bounded (plus PAUSE/deadline checks every iteration) so a
        permanently failing video on a flapping connection can never stall
        the batch forever. Later retries reuse cached metadata/aux files.
        """
        outage_retries = 0
        overload_retries = 0
        max_outage_retries = max(6, self.config.max_attempts * 2)
        while True:
            if self._pause_requested():
                report.paused = True
                return
            if deadline is not None and time.monotonic() >= deadline:
                report.session_exhausted = True
                return
            failed, errors = report.failed, len(report.errors)
            self._process_record(
                store, client, video_id, report, reuse, force, deadline, hf_client=hf_client
            )
            if report.overloaded:
                if overload_retries >= OVERLOAD_MAX_RETRIES:
                    self.logger.error(
                        "archive.org still overloaded after %d backoff retries for %s; "
                        "stopping this batch (attempt not counted)",
                        overload_retries,
                        video_id,
                    )
                    return
                overload_retries += 1
                wait = min(
                    OVERLOAD_BASE_SECONDS * 2 ** (overload_retries - 1), OVERLOAD_MAX_SECONDS
                )
                self.logger.warning(
                    "archive.org overloaded; waiting %ds before retrying %s "
                    "(attempt not counted, retry %d/%d), already-uploaded files "
                    "will be skipped on resume",
                    wait,
                    video_id,
                    overload_retries,
                    OVERLOAD_MAX_RETRIES,
                )
                if not self._sleep_or_pause(wait):
                    report.overloaded = False
                    report.paused = True
                    return
                report.overloaded = False
                continue
            if report.blocked:
                return  # session-wide auth block; batch loop stops on this
            if report.failed == failed:
                return
            if not self._outage_now("archive.org" if client is not None else "www.youtube.com"):
                return
            if outage_retries >= max_outage_retries:
                self.logger.error(
                    "Video %s still failing after %d outage retries; giving up on it "
                    "for this run (attempt counted)",
                    video_id,
                    outage_retries,
                )
                return
            outage_retries += 1
            self.logger.warning(
                "Video %s failed during an internet outage; waiting to retry it "
                "(attempt not counted, resumable transfer resumes, retry %d/%d)",
                video_id,
                outage_retries,
                max_outage_retries,
            )
            try:
                resumed = wait_for_internet(
                    self.logger, should_stop=self._pause_requested, deadline=deadline
                )
            except KeyboardInterrupt:
                report.failed = failed
                del report.errors[errors:]
                self._safe_set_status(store, video_id, STATUS_INTERRUPTED, "Interrupted by user")
                store.refund_attempt(video_id)
                raise
            report.failed = failed
            del report.errors[errors:]
            store.refund_attempt(video_id)
            # Reuse cached info only when it actually exists (a first-attempt
            # metadata outage leaves no cache and must retry with a live fetch).
            cache = self.config.downloads_dir / video_id / "bundle" / "source.info.json"
            reuse = reuse or cache.exists()
            if not resumed:
                if deadline is not None and time.monotonic() >= deadline:
                    report.session_exhausted = True
                else:
                    report.paused = True
                return

    @staticmethod
    def _forget_journal(client, video_id: str) -> None:
        forget = getattr(client, "forget_journal", None)
        if callable(forget):
            forget(video_id)

    def _track_phase(self, video_id: str, phase: str) -> None:
        if self._progress is not None:
            self._progress.set_phase(video_id, phase)

    def _progress_tick(self, label: str, done: int, total: int) -> None:
        if self._progress is None:  # dashboard replaces the per-item bar
            progress(label, done, total, self.logger)

    def _stop_if_blocked(self, report: RunReport) -> bool:
        if not report.blocked:
            return False
        self.logger.error(BLOCKED_HELP)
        return True

    def _stop_if_overloaded(self, report: RunReport) -> bool:
        if not report.overloaded:
            return False
        self.logger.error(ARCHIVE_OVERLOADED_HELP)
        return True

    def _pace(self, report: RunReport) -> bool:
        """Real-user pacing between videos; False when PAUSE was requested."""
        delay = self.config.request_delay_seconds
        if delay <= 0:
            return True
        self.logger.debug("Pacing %.1fs between videos", delay)
        deadline = time.monotonic() + delay
        while time.monotonic() < deadline:
            if self._pause_requested():
                report.paused = True
                return False
            time.sleep(min(1.0, deadline - time.monotonic()))
        return True

    def _wait_online(self, report: RunReport, deadline: float | None = None) -> bool:
        """Wait out an outage before starting a video; False means stop."""
        if self._pause_requested():
            report.paused = True
            return False
        if deadline is not None and time.monotonic() >= deadline:
            report.session_exhausted = True
            return False
        if is_online():
            # Re-check after the probe: PAUSE/deadline may have arrived during it.
            if self._pause_requested():
                report.paused = True
                return False
            if deadline is not None and time.monotonic() >= deadline:
                report.session_exhausted = True
                return False
            return True
        if not wait_for_internet(self.logger, should_stop=self._pause_requested, deadline=deadline):
            if deadline is not None and time.monotonic() >= deadline:
                report.session_exhausted = True
            else:
                report.paused = True
            return False
        return True

    def _restore_prior_status(
        self,
        store: StateStore,
        video_id: str,
        prior_status: str,
        error: str | None,
        item_id: str | None = None,
    ) -> None:
        restore = (
            prior_status
            if prior_status
            in (STATUS_DOWNLOADED, STATUS_PREPARED, STATUS_INTERRUPTED, STATUS_AWAITING_VERIFY)
            else STATUS_PENDING
        )
        self._safe_set_status(store, video_id, restore, error, item_id)

    def _safe_set_status(
        self, store: StateStore, video_id: str, status: str, error=None, item_id: str | None = None
    ) -> None:
        try:
            # Atomic conditional transition: never overwrite a completed
            # record, with no get/set TOCTOU window between workers.
            store.set_status_if_not_complete(video_id, status, error=error, item_id=item_id)
        except Exception:
            self.logger.exception("Could not update state for %s to %s", video_id, status)

    def compare_all(self, refresh: bool = True) -> list[dict]:
        with RunLock(self.config.lock_path), StateStore(self.config.database_path) as store:
            if refresh:
                try:
                    self._discover(store, RunReport())
                except YouTubeBlockedError:
                    self.logger.error(BLOCKED_HELP)
                    raise  # session-wide; a stale compare would mislead
                except EnumerationError as exc:
                    self.logger.warning("Could not refresh the channel list: %s", exc)
            return compare(self.config, store, self.logger)

    def auto(self, batch: int = 5, interval_minutes: int = 360) -> bool:
        """Run forever: compare, download a batch, upload it, repeat.

        Returns True when it stopped because YouTube blocked the session.
        """
        if batch < 1:
            raise ArchiverError("auto --batch must be at least 1")
        if interval_minutes < 1:
            raise ArchiverError("auto --interval must be at least 1 minute")
        load_credentials(required=True)
        keep_awake()
        blocked_stop = False
        last_reset = last_compare = float("-inf")
        while not self._pause_requested():
            idle = True
            try:
                if not wait_for_internet(self.logger, should_stop=self._pause_requested):
                    break
                now = time.monotonic()
                if now - last_reset > 86400:
                    with StateStore(self.config.database_path) as store:
                        store.reset_failed()
                    last_reset = now
                if self._pause_requested():
                    break
                refresh = now - last_compare > interval_minutes * 60
                if refresh:
                    self.compare_all()
                    last_compare = now
                if self._pause_requested():
                    break
                first_upload = self.upload()
                if self._pause_requested():
                    break
                if first_upload.blocked or first_upload.overloaded:
                    blocked_stop = True
                    break
                report = self.download(RunOptions(discover=False, limit=batch))
                if self._pause_requested():
                    break
                uploaded = self.upload()
                idle = not (report.downloaded or uploaded.completed)
                if report.blocked or uploaded.blocked or report.overloaded or uploaded.overloaded:
                    # Already-downloaded bundles above still got uploaded;
                    # more work needs operator cookies or archive.org S3
                    # capacity. Stop cleanly.
                    blocked_stop = True
                    break
            except KeyboardInterrupt:
                raise
            except YouTubeBlockedError:
                blocked_stop = True  # help already logged at the raise site
                break
            except Exception:
                self.logger.exception("Cycle failed; retrying in 5 minutes")
                if not self._sleep_or_pause(300):
                    break
                continue
            if idle:
                self.logger.info("Nothing to do; sleeping")
                if not self._sleep_or_pause(interval_minutes * 60):
                    break
        if blocked_stop:
            self.logger.error("Stopped: session blocked or overloaded (see fix above)")
        elif self._pause_requested():
            self.logger.warning("Pause marker found; stopping (use `resume` to clear it)")
        return blocked_stop

    def _sleep_or_pause(self, seconds: float) -> bool:
        """Sleep in 1s ticks; False when PAUSE is requested."""
        for _ in range(int(seconds)):
            if self._pause_requested():
                return False
            time.sleep(1)
        return not self._pause_requested()

    def verify_all(self, only_ids: tuple[str, ...] = ()) -> VerifyReport:
        credentials = load_credentials(required=True)
        assert credentials is not None
        client = ArchiveOrgClient(self.config, credentials, self.logger)
        report = VerifyReport()
        with RunLock(self.config.lock_path), StateStore(self.config.database_path) as store:
            records = store.complete_records()
            if only_ids:
                wanted = set(only_ids)
                records = [record for record in records if record.video_id in wanted]
            if not records:
                raise ArchiverError("No complete archive records are available to verify")
            for record in records:
                identifier = record.item_id or make_item_identifier(self.config, record.video_id)
                try:
                    result = client.verify_remote_item(identifier, record.video_id)
                    report.checked += 1
                    report.verified += 1
                    self.logger.info(
                        "Verified %s (%d files, %s)",
                        result.item_url,
                        result.remote_files,
                        human_bytes(result.total_size),
                    )
                except Exception as exc:
                    report.checked += 1
                    report.failed += 1
                    message = f"{record.video_id}: {exc}"
                    report.errors.append(message)
                    self.logger.error("Verification failed for %s", message)
        return report

    def discover_only(self) -> ChannelSnapshot:
        with RunLock(self.config.lock_path), StateStore(self.config.database_path) as store:
            report = RunReport()
            snapshot = self._discover(store, report)
        return snapshot

    def _discover(self, store: StateStore, report: RunReport) -> ChannelSnapshot:
        snapshot = self.youtube.list_channel()
        discovered = [
            DiscoveredVideo(
                video_id=entry.video_id,
                url=entry.url,
                title=entry.title,
                upload_date=entry.upload_date,
                duration=entry.duration,
                tab=entry.tab,
            )
            for entry in snapshot.entries
        ]
        store.upsert_many(discovered)
        report.discovered = len(discovered)
        self._write_discovery_snapshot(snapshot)
        self.logger.info(
            "Discovery: %d unique public videos across %s",
            len(discovered),
            ", ".join(self.config.tabs),
        )
        return snapshot

    def _write_discovery_snapshot(self, snapshot: ChannelSnapshot) -> None:
        path = self.config.state_dir / "discovery.json"
        payload = {
            "channel_id": snapshot.channel_id,
            "title": snapshot.title,
            "description": snapshot.description,
            "url": snapshot.url,
            "captured_at": snapshot.captured_at,
            "follower_count": snapshot.follower_count,
            "entries": [
                {
                    "video_id": entry.video_id,
                    "title": entry.title,
                    "url": entry.url,
                    "tab": entry.tab,
                    "duration": entry.duration,
                    "upload_date": entry.upload_date,
                }
                for entry in snapshot.entries
            ],
        }
        atomic_write_text(
            path,
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        )

    def _save_discovery_report(self, store: StateStore, report: RunReport) -> None:
        path = self.config.state_dir / "last-run.json"
        payload = {
            "finished_at": utc_iso(),
            "report": report.__dict__,
            "counts": store.counts(),
        }
        atomic_write_text(
            path,
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        )

    def _remote_complete_resilient(
        self, client, record, reconcile, store, report, deadline
    ) -> bool:
        """Remote-complete check that survives a mid-batch internet drop:
        waits and retries on outage instead of aborting the whole batch."""
        for _ in range(3):
            try:
                return self._remote_already_complete(
                    client, record.video_id, record.status, reconcile, store, report
                )
            except Exception as exc:
                if not self._outage_now("archive.org"):
                    message = f"remote check failed: {exc}"
                    store.start_attempt(record.video_id)
                    self._safe_set_status(store, record.video_id, STATUS_FAILED, message)
                    report.failed += 1
                    report.errors.append(f"{record.video_id}: {message}")
                    self.logger.error("Video %s failed: %s", record.video_id, message)
                    return True
                self.logger.warning(
                    "Remote check for %s failed during an outage; waiting: %s",
                    record.video_id,
                    exc,
                )
                if not wait_for_internet(
                    self.logger, should_stop=self._pause_requested, deadline=deadline
                ):
                    if deadline is not None and time.monotonic() >= deadline:
                        report.session_exhausted = True
                    else:
                        report.paused = True
                    return True
        return False

    def _remote_already_complete(
        self,
        client: ArchiveOrgClient,
        video_id: str,
        status: str,
        reconcile: bool,
        store: StateStore,
        report: RunReport,
    ) -> bool:
        if status == STATUS_PENDING and not reconcile:
            return False
        identifier = make_item_identifier(self.config, video_id)
        remote = client.remote_state(identifier, video_id)
        if remote.exists and not remote.owned:
            message = (
                f"archive.org identifier collision at {identifier}: "
                f"remote youtube_id={remote.youtube_id!r}"
            )
            store.start_attempt(video_id)  # count the attempt so it is not retried forever
            store.set_status(video_id, STATUS_FAILED, error=message, item_id=identifier)
            report.failed += 1
            report.errors.append(f"{video_id}: {message}")
            self.logger.error(message)
            return True
        if remote.complete:
            # Never trust the flag alone: a corrupted/incomplete item can
            # carry archive_status=complete remotely. Verify the listing
            # against the manifest (sizes + MD5s); on mismatch fall
            # through to the repair upload path instead of completing.
            if not client.remote_files_ok(identifier):
                self.logger.warning(
                    "Remote item %s is flagged complete but its files don't match "
                    "its manifest; repairing via upload path",
                    identifier,
                )
                return False
            self.logger.info("Remote archive already complete: %s", remote.item_url)
            store.mark_complete(video_id, identifier)
            self._forget_journal(client, identifier)
            self._completed_ids.append(video_id)
            self._track_phase(video_id, "done")
            report.skipped += 1
            self._cleanup(video_id)
            return True
        return False

    def _process_record(
        self,
        store: StateStore,
        client: ArchiveOrgClient | None,
        video_id: str,
        report: RunReport,
        reuse_cached_info: bool = False,
        force: bool = False,
        deadline: float | None = None,
        hf_client: HuggingFaceClient | None = None,
    ) -> None:
        prior = store.get(video_id)
        prior_status = prior.status if prior else STATUS_PENDING
        if prior_status == STATUS_COMPLETE:
            return  # pipelined download racing a remote-complete mark: never resurrect
        self._track_phase(video_id, "building")
        store.start_attempt(video_id)
        identifier = make_item_identifier(self.config, video_id)
        item_id: str | None = None
        try:
            self.logger.info("Processing https://www.youtube.com/watch?v=%s", video_id)
            info = self._fetch_video_info(video_id, reuse_cached_info, prior_status)
            store.update_metadata(
                video_id,
                title=str(info.get("title") or ""),
                upload_date=str(info.get("upload_date") or "") or None,
                duration=_duration_int(info),
            )
            plan = build_archive_plan(info)
            captured_at = _stable_captured_at(self.config, video_id)
            aux_dir = self.config.downloads_dir / video_id / "aux"
            if reuse_cached_info and aux_dir.is_dir():
                auxiliary = _cached_auxiliary(aux_dir)
            else:
                auxiliary = self.youtube.download_auxiliary(info, aux_dir)
            bundle = self.builder.build(
                info,
                plan,
                identifier=identifier,
                captured_at=captured_at,
                auxiliary=auxiliary,
            )
            item_id = identifier
            if self._progress is not None:
                self._progress.register_files(
                    video_id,
                    {a.remote_name: a.size for a in bundle.artifacts},
                )
                self._track_phase(video_id, "uploading")
            if hf_client is not None:
                # Hugging Face first: if it fails, the local bundle and the
                # prior status are preserved for a later retry (HF resume
                # skips finished files), and archive.org is not attempted
                # until both platforms have this item. Overload propagates
                # to the backoff handler below.
                try:
                    with self._hf_lock:
                        sent = hf_client.sync_bundle(bundle)
                except ArchiveOverloadedError:
                    raise
                except Exception as exc:
                    store.refund_attempt(video_id)
                    self._restore_prior_status(
                        store, video_id, prior_status, f"Hugging Face upload failed: {exc}"
                    )
                    report.failed += 1
                    report.errors.append(f"{video_id}: Hugging Face upload failed: {exc}")
                    self.logger.error(
                        "Hugging Face upload failed for %s (item kept for retry): %s",
                        video_id,
                        exc,
                    )
                    return
                self.logger.info(
                    "Hugging Face: %d file(s) sent for %s to %s",
                    sent,
                    video_id,
                    hf_client.repo_id,
                )
                if client is None:
                    # HF-only mode: IA state is untouched by design, and
                    # the attempt is refunded so re-runs stay idempotent.
                    store.refund_attempt(video_id)
                    self._restore_prior_status(store, video_id, prior_status, None)
                    report.downloaded += 1
                    return
            metadata = build_item_metadata_for_bundle(self.config, info, bundle)
            manifest = bundle.manifest_artifact
            checksums = bundle.checksum_artifact
            if manifest is not None:
                metadata["archive_manifest_sha256"] = manifest.sha256
            if checksums is not None:
                metadata["archive_checksums_sha256"] = checksums.sha256
            metadata["archive_file_count"] = str(len(bundle.artifacts))
            metadata["archive_total_bytes"] = str(bundle.total_size)
            if client is None:
                if store.set_status_if_not_complete(
                    video_id, STATUS_DOWNLOADED, item_id=identifier
                ):
                    report.downloaded += 1
                return
            if self._pause_requested() or (deadline is not None and time.monotonic() >= deadline):
                # Bundle is built and kept locally; upload next run without
                # re-downloading. PAUSE/deadline are honoured at this phase
                # gate (mid-download interrupt remains "after current step").
                store.set_status_if_not_complete(video_id, STATUS_DOWNLOADED, item_id=identifier)
                if self._pause_requested():
                    report.paused = True
                else:
                    report.session_exhausted = True
                self.logger.warning(
                    "Stopping before upload of %s; bundle kept for later upload", video_id
                )
                return
            store.set_status(video_id, STATUS_PREPARED, item_id=identifier)
            store.set_status(video_id, STATUS_UPLOADING, item_id=identifier)
            if prior_status in (STATUS_PREPARED, STATUS_AWAITING_VERIFY):
                # Files already sent in an earlier pass; only verify/finalize
                # remains — never re-enter the upload path for this item.
                result = client.finish_prepared_bundle(bundle, metadata)
            else:
                result = client.archive_bundle(bundle, metadata, force=force)
            store.mark_complete(video_id, identifier)
            self._forget_journal(client, identifier)
            self._completed_ids.append(video_id)
            self._track_phase(video_id, "done")
            report.completed += 1
            self.logger.info(
                "Completed %s: %s (%d files, %s)",
                video_id,
                result.item_url,
                result.remote_files,
                human_bytes(result.total_size),
            )
            self._cleanup(video_id)
        except VideoLiveError:
            self._track_phase(video_id, "live")
            self._safe_set_status(store, video_id, STATUS_LIVE, "Video is currently live")
            report.live += 1
            self.logger.warning("Deferring live video %s", video_id)
        except VideoUpcomingError:
            self._track_phase(video_id, "upcoming")
            self._safe_set_status(store, video_id, STATUS_UPCOMING, "Video is upcoming")
            report.upcoming += 1
            self.logger.warning("Deferring upcoming video %s", video_id)
        except VideoUnavailableError as exc:
            self._track_phase(video_id, "unavailable")
            self._safe_set_status(store, video_id, STATUS_UNAVAILABLE, str(exc))
            report.unavailable += 1
            self.logger.warning("Video unavailable: %s: %s", video_id, exc)
        except ItemCollisionError as exc:
            self._safe_set_status(store, video_id, STATUS_FAILED, str(exc), item_id)
            report.failed += 1
            report.errors.append(f"{video_id}: {exc}")
            self.logger.error("Identifier collision for %s: %s", video_id, exc)
        except YouTubeBlockedError as exc:
            # Not this video's fault: refund the attempt and let the batch
            # loop stop instead of failing every remaining video the same
            # way. Preserve a ready-to-upload prior status (downloaded/
            # prepared) so `upload` does not silently skip the bundle;
            # anything else goes back to pending.
            store.refund_attempt(video_id)
            restore = (
                prior_status
                if prior_status in (STATUS_DOWNLOADED, STATUS_PREPARED, STATUS_AWAITING_VERIFY)
                else STATUS_PENDING
            )
            self._safe_set_status(store, video_id, restore, str(exc), item_id)
            self._track_phase(video_id, "blocked")
            report.blocked = True
            self.logger.error("YouTube blocked for %s; stopping batch", video_id)
        except ArchiveOverloadedError as exc:
            # archive.org S3 overload is environmental, not this item's
            # fault: refund the attempt, preserve a ready status, and let
            # _resilient back off and retry instead of failing the item.
            store.refund_attempt(video_id)
            restore = (
                prior_status
                if prior_status
                in (
                    STATUS_DOWNLOADED,
                    STATUS_PREPARED,
                    STATUS_INTERRUPTED,
                    STATUS_AWAITING_VERIFY,
                )
                else STATUS_PENDING
            )
            self._safe_set_status(store, video_id, restore, str(exc), item_id)
            self._track_phase(video_id, "backoff")
            report.overloaded = True
            self.logger.error("archive.org overloaded during %s; backing off", video_id)
        except RemoteIndexingPendingError as exc:
            # Uploaded fine; archive.org's listing just hasn't caught up.
            # Park as awaiting_verify (attempt refunded) — the next upload
            # pass verifies without re-sending a single file. This status
            # is not "active", so reset_stale never clobbers it.
            store.refund_attempt(video_id)
            self._track_phase(video_id, "parked")
            self._safe_set_status(store, video_id, STATUS_AWAITING_VERIFY, str(exc), item_id)
            report.skipped += 1
            self.logger.warning(
                "Uploaded %s to archive.org; remote listing still catching up, "
                "verification deferred to next upload run: %s",
                video_id,
                exc,
            )
        except KeyboardInterrupt:
            self._track_phase(video_id, "interrupted")
            store.refund_attempt(video_id)  # an interruption is not a failure
            try:
                store.set_status(
                    video_id,
                    STATUS_INTERRUPTED,
                    error="Interrupted by user",
                    item_id=item_id,
                )
            except Exception:
                self.logger.exception("Could not mark %s interrupted", video_id)
            raise
        except Exception as exc:
            self._track_phase(video_id, "failed")
            self._safe_set_status(store, video_id, STATUS_FAILED, str(exc), item_id)
            report.failed += 1
            report.errors.append(f"{video_id}: {exc}")
            if isinstance(exc, ArchiverError):
                self.logger.error("Video %s failed: %s", video_id, exc)
            else:
                self.logger.exception("Video %s failed unexpectedly", video_id)

    def _fetch_video_info(
        self, video_id: str, reuse_cached: bool, prior_status: str | None = None
    ) -> dict[str, Any]:
        return _fetch_or_cached_info(
            self.config, self.youtube, self.logger, video_id, reuse_cached, prior_status
        )

    def _cleanup(self, video_id: str) -> None:
        if self._defer_cleanup:
            return  # deleted after the end-of-run checksum sweep instead
        self._do_cleanup(video_id)

    def _do_cleanup(self, video_id: str) -> None:
        if not self.config.cleanup_after_upload:
            return
        try:
            remove_video_workdir(self.config, video_id)
        except Exception as exc:
            self.logger.warning("Could not clean local files for %s: %s", video_id, exc)

    def _pause_requested(self) -> bool:
        return self.config.pause_path.exists()


def _duration_int(info: dict[str, Any]) -> int | None:
    value = info.get("duration")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    result = round(value)
    return result if result >= 0 else None


def _cached_auxiliary(directory: Path) -> AuxiliaryFiles:
    thumbnail = directory / "thumbnail.jpg"
    return AuxiliaryFiles(
        thumbnail=thumbnail if thumbnail.is_file() else None,
        subtitles=tuple(sorted(directory.glob("captions-*"))),
        warnings=(),
    )


def _format_elapsed(seconds: float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes}m {secs}s"
    if minutes:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def build_collection_request(config: AppConfig, store: StateStore) -> str:
    records = store.complete_records()
    if not records:
        raise ArchiverError("No complete archive items are available")
    item_lines = [
        f"- {record.title or record.video_id}: https://archive.org/details/{record.item_id}"
        for record in records
        if record.item_id
    ]
    if not item_lines:
        raise ArchiverError("No complete archive records have item identifiers")
    count = len(item_lines)
    warning = ""
    if count < 50:
        warning = (
            "NOTE: Internet Archive's dedicated collection process normally expects a "
            f"list of at least 50 items; this list has only {count}.\n\n"
        )
    return f"""{warning}To: info@archive.org
Subject: Collection request for a The Plain Bagel preservation archive

Hello Internet Archive team,

I maintain a non-commercial preservation archive of the YouTube channel
The Plain Bagel ({config.channel_url}) at:
https://archive.org/details/{config.collection}

The creator granted written permission for non-commercial archival use. All
copyright remains with Richard Coffin / The Plain Bagel. The material is not
public domain, has no Creative Commons license, and has no commercial license.
The complete permission correspondence is held privately and can be provided
on request.

I would like to request a dedicated collection for these items.

Uploader account email: {config.archiver_email}
Current collection: {config.collection}
Requested collection name: The Plain Bagel Archive
Suggested collection identifier: theplainbagel-archive
Subject/tag: The Plain Bagel
Items currently archived: {count}

Collection description:
Non-commercial preservation copies of public YouTube videos from The Plain
Bagel, a finance education channel by Richard Coffin. All rights remain with
the creator. This archive is not public domain and grants no commercial
license. Permission was granted for non-commercial preservation only.

Item list:
{os.linesep.join(item_lines)}

Please let me know whether a dedicated collection can be created and whether
any additional information or formatting is required.

Thank you,
{config.archiver_email}
"""
