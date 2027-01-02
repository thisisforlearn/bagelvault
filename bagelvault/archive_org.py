# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import re
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

import requests
import requests.adapters

from .artifacts import ArchiveBundle
from .config import AppConfig, ArchiveCredentials
from .errors import (
    ArchiveOverloadedError,
    ItemCollisionError,
    RemoteIndexingPendingError,
    UploadError,
    UploadVerificationError,
)
from .logging_utils import redact
from .utils import atomic_write_text, human_bytes, md5_file, utc_iso

SCRIPT_URL = "https://archive.org/download/{identifier}/{name}"
METADATA_URL = "https://archive.org/metadata/{identifier}"
DEFAULT_REQUEST_TIMEOUT = 120

# archive.org S3 overload/rate-limit markers (2026-12-30 field failure:
# every file retried 8x30s, re-uploading whole files, then the video was
# marked failed and the next video hammered immediately).
OVERLOAD_MARKERS = (
    "total_tasks_queued exceeds global_limit",
    "please reduce your request rate",
    "s3 is overloaded",
    "too many requests",
    # Transport failures against IA S3 (field: SSLEOFError mid-PUT at 93%
    # and at 2%): at 1 MiB/s the connection dies, and retrying the whole
    # batch immediately just burns another attempt. Back off instead.
    "max retries exceeded",
    "sslerror",
    "eof occurred in violation of protocol",
    "connection reset by peer",
    "remote disconnected",
    "connection aborted",
    "short term bucket lock",
    "bucket name is not available",
    "bucket namespace is shared",
    "read timed out",
    "connectionerror",
    "temporarily unavailable",
    "bad gateway",
    "gateway timeout",
    "internal error. please try again",
    "upload deadline exceeded",
)

ARCHIVE_OVERLOADED_HELP = (
    "archive.org is overloaded / rate-limiting uploads (S3 queue full). "
    "Backing off before retrying; already-uploaded files are skipped on "
    "resume and backoff retries do not count as item failures."
)


def is_archive_overloaded(text: object) -> bool:
    lowered = str(text).lower()
    return any(marker in lowered for marker in OVERLOAD_MARKERS)


class _UploadCancelled(Exception):
    """Internal: task was cancelled before starting (peer failure)."""


def _upload_deadline_seconds(size_bytes: int) -> float:
    """Total per-file deadline: allows a legitimately slow 0.08 MiB/s
    trickle, clamped to [10 min, 3 h]. A 938 MiB master at IA's current
    ~0.23 MiB/s needs ~4100s — the old 3600s cap aborted it at 93%."""
    size_mib = size_bytes / (1024 * 1024)
    return max(600.0, min(10800.0, size_mib * 12))


class _DeadlineReader:
    """File wrapper enforcing a total upload deadline and reporting bytes sent.

    Raises TimeoutError once the deadline passes, which aborts the PUT
    (a trickling server that keeps each read-gap tiny can otherwise hold
    a file forever — read timeouts alone never fire in that case).
    """

    mode = "rb"  # urllib3/http.client inspect .mode on file-like bodies

    def __init__(self, handle, deadline_seconds: float, on_progress=None):
        self._handle = handle
        self._deadline = deadline_seconds
        self._on_progress = on_progress
        self._started = time.monotonic()
        self.sent = 0
        self.timed_out = False
        self.name = getattr(handle, "name", None)

    @property
    def closed(self) -> bool:
        return bool(getattr(self._handle, "closed", False))

    def read(self, size: int = -1) -> bytes:
        if time.monotonic() - self._started > self._deadline:
            self.timed_out = True
            raise TimeoutError("upload deadline exceeded")
        chunk = self._handle.read(size)
        if chunk:
            self.sent += len(chunk)
            if self._on_progress is not None:
                self._on_progress(self.sent)
        return chunk

    def fileno(self):
        return self._handle.fileno()

    def tell(self) -> int:
        return self._handle.tell()

    def seek(self, offset: int, whence: int = 0) -> int:
        position = self._handle.seek(offset, whence)
        self.sent = self._handle.tell()
        return position

    def readable(self) -> bool:
        return True

    def close(self) -> None:
        self._handle.close()


class AdaptiveLimiter:
    """TCP-style AIMD concurrency window for parallel file uploads.

    Starts cautious (2), grows additively toward the configured cap while
    uploads succeed (quiet archive.org -> use the bandwidth), and halves
    instantly on overload/transport failure (busy archive.org -> back
    off). The floor is always 1: parallelism never drops to zero.
    """

    def __init__(self, max_concurrency: int, minimum: int = 1, initial: float = 2.0):
        self._min = minimum
        self._max = max(minimum, int(max_concurrency))
        self._value = min(max(initial, float(minimum)), float(self._max))
        self._lock = threading.Lock()

    def current(self) -> int:
        with self._lock:
            return max(self._min, min(self._max, round(self._value)))

    def on_success(self) -> None:
        with self._lock:
            self._value = min(float(self._max), self._value + 1.0 / max(self._value, 1.0))

    def on_overload(self) -> None:
        with self._lock:
            self._value = max(float(self._min), self._value / 2)


def _is_congested(elapsed_seconds: float, size_bytes: int) -> bool:
    """Latency signal: a large file crawling far below normal IA speed
    means the server is saturating even though no error was raised."""
    mib = size_bytes / (1024 * 1024)
    return mib >= 10 and elapsed_seconds / mib > 60


@dataclass(frozen=True)
class ArchiveResult:
    identifier: str
    item_url: str
    status: str
    uploaded_files: int
    remote_files: int
    total_size: int
    manifest_sha256: str | None


@dataclass(frozen=True)
class RemoteState:
    identifier: str
    exists: bool
    owned: bool
    complete: bool
    youtube_id: str | None
    item_url: str


class ArchiveOrgClient:
    def __init__(
        self,
        config: AppConfig,
        credentials: ArchiveCredentials,
        logger: logging.Logger,
    ):
        self.config = config
        self.credentials = credentials
        self.logger = logger
        try:
            from internetarchive import get_item
        except ImportError as exc:
            raise UploadError("internetarchive is not installed; install requirements.txt") from exc
        self._get_item = get_item
        self.http = requests.Session()
        self.http.headers.update({"User-Agent": "bagelvault/1.0"})
        self._ia_config: dict[str, Any] = {
            "s3": {
                "access": credentials.access_key,
                "secret": credentials.secret_key,
            },
            "general": {"secure": True},
        }
        # One adaptive window for ALL uploads through this client: parallel
        # items share the same global in-flight cap, so archive.org never
        # sees more concurrent files than AIMD currently allows.
        self._upload_limiter = AdaptiveLimiter(config.upload_max_concurrency, initial=3.0)
        # Library tqdm bars garble badly under parallelism; the runner
        # turns these off unless effectively sequential.
        self.progress_bars = True
        self._upload_gate = threading.Condition()
        self._upload_inflight = 0
        self._inflight_since: dict[tuple[str, str], float] = {}
        self._inflight_alarmed: set[tuple[str, str]] = set()
        self._last_congestion_cut = 0.0
        # Optional dashboard hook: fn(event, video_id, filename, size).
        self.file_progress_hook: Callable[[str, str, str, int], None] | None = None
        # Persistent sent-files journal (set by the runner): survives
        # restarts, so resume never re-sends a file the server accepted
        # merely because its listing still lags.
        self.journal_dir: Path | None = None
        self._journal_lock = threading.Lock()
        # Direct S3 PUT path (runner enables it): bypasses the library's
        # process-global send lock that serializes parallel uploads.
        self.use_direct_put = False
        self._tls = threading.local()

    def _check_inflight_alarms_locked(self) -> None:
        """Caller must hold _upload_gate. Logs once per stuck file, and
        halves concurrency when large files have been crawling in flight
        for >10 minutes with no completion signal (latency congestion
        that error-based AIMD cannot see)."""
        now = time.monotonic()
        for key, started in list(self._inflight_since.items()):
            if key in self._inflight_alarmed:
                continue
            if now - started > 1800:
                self._inflight_alarmed.add(key)
                self.logger.warning(
                    "Upload of %s to %s in flight for over 30 minutes "
                    "(read-gap timeout will abort stalled transfers)",
                    key[1],
                    key[0],
                )
        if (
            self._upload_limiter.current() > 1
            and now - self._last_congestion_cut > 300
            and any(now - started > 600 for started in self._inflight_since.values())
        ):
            self._last_congestion_cut = now
            self._upload_limiter.on_overload()
            self.logger.warning(
                "Files crawling in flight over 10 minutes; reducing upload concurrency to %d",
                self._upload_limiter.current(),
            )

    # Journal entries expire: a journaled file that still is not in the
    # remote listing after this age is assumed lost and re-sent (a fresh
    # entry only bridges normal listing lag).
    JOURNAL_EXPIRY_SECONDS = 600

    def _journal_path(self, identifier: str) -> Path | None:
        if self.journal_dir is None or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._-]{4,79}", identifier or ""
        ):
            return None
        return self.journal_dir / f"{identifier}.json"

    def _journal_entries(self, identifier: str) -> dict[str, dict]:
        path = self._journal_path(identifier)
        if path is None:
            return {}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        files = data.get("files") if isinstance(data, dict) else None
        if not isinstance(files, dict):
            return {}
        entries: dict[str, dict] = {}
        for name, value in files.items():
            if isinstance(value, dict):
                entries[str(name)] = {
                    "sha256": str(value.get("sha256") or ""),
                    "sent_at": float(value.get("sent_at") or 0),
                }
            elif isinstance(value, str):  # legacy plain-sha entries: expired
                entries[str(name)] = {"sha256": value, "sent_at": 0.0}
        return entries

    def _journal_entry(self, bundle, artifact) -> dict | None:
        entry = self._journal_entries(bundle.identifier).get(artifact.remote_name)
        if entry is None or entry.get("sha256") != artifact.sha256:
            return None
        return entry

    def _journal_write(self, identifier: str, video_id: str, files: dict) -> None:
        path = self._journal_path(identifier)
        if path is None:
            return
        with contextlib.suppress(OSError):
            atomic_write_text(
                path,
                json.dumps(
                    {"identifier": identifier, "video_id": video_id, "files": files},
                    sort_keys=True,
                ),
            )

    def _journal_record(self, bundle, artifact) -> None:
        with self._journal_lock:
            files = self._journal_entries(bundle.identifier)
            files[artifact.remote_name] = {
                "sha256": artifact.sha256,
                "sent_at": int(time.time()),
            }
            self._journal_write(bundle.identifier, bundle.video_id, files)

    def _journal_forget_entry(self, bundle, artifact) -> None:
        with self._journal_lock:
            files = self._journal_entries(bundle.identifier)
            if files.pop(artifact.remote_name, None) is not None:
                self._journal_write(bundle.identifier, bundle.video_id, files)

    def forget_journal(self, identifier: str) -> None:
        path = self._journal_path(identifier)
        if path is not None:
            with self._journal_lock, contextlib.suppress(OSError):
                path.unlink(missing_ok=True)

    def _hook(self, event: str, bundle, artifact) -> None:
        if self.file_progress_hook is None:
            return
        with contextlib.suppress(Exception):  # progress must never break an upload
            self.file_progress_hook(
                event,
                bundle.video_id,
                artifact.remote_name if artifact is not None else "",
                artifact.size if artifact is not None else 0,
            )

    def _redact(self, value: object) -> str:
        return redact(str(value), [self.credentials.access_key, self.credentials.secret_key])

    def item_url(self, identifier: str) -> str:
        return f"https://archive.org/details/{identifier}"

    def check_collection(self) -> bool:
        item = self._retry(
            "read collection metadata",
            lambda: self._get_item(
                self.config.collection,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            ),
        )
        if not item.exists:
            return False
        metadata = item.metadata or {}
        return bool(
            item.item_metadata.get("is_collection") or metadata.get("mediatype") == "collection"
        )

    def archive_bundle(
        self,
        bundle: ArchiveBundle,
        metadata: dict[str, Any],
        *,
        force: bool = False,
    ) -> ArchiveResult:
        self._validate_bundle(bundle)
        item = self._retry(
            "read item metadata",
            lambda: self._get_item(
                bundle.identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            ),
        )
        if item.exists:
            self._assert_owned_item(item, bundle)
            if force:
                self.logger.info(
                    "Refreshing archive item %s (--force bypasses the complete shortcut)",
                    bundle.identifier,
                )
            elif self._remote_is_complete(item, bundle):
                self.logger.info("%s is already complete on archive.org", bundle.identifier)
                return ArchiveResult(
                    identifier=bundle.identifier,
                    item_url=self.item_url(bundle.identifier),
                    status="already_complete",
                    uploaded_files=0,
                    remote_files=len(self._remote_file_map(item)),
                    total_size=bundle.total_size,
                    manifest_sha256=(
                        bundle.manifest_artifact.sha256 if bundle.manifest_artifact else None
                    ),
                )
            self.logger.info("Resuming incomplete archive item %s", bundle.identifier)
        else:
            self.logger.info("Creating archive item %s", bundle.identifier)

        upload_metadata = dict(metadata)
        upload_metadata["archive_status"] = "uploading"
        upload_metadata = _clean_metadata(upload_metadata)
        if item.exists:
            self._modify_metadata(item, upload_metadata)

        # Per-file resume: skip files already remote with the right size, and
        # never wrap the whole multi-GB upload in a blind retry (a failure at
        # 95% would restart from file #1). Files upload one at a time via
        # _upload_one_file, which checks remote state before any re-upload.
        remote_map: dict[str, Any] = {}
        if item.exists:
            try:
                remote_map = self._remote_file_map(item)
            except UploadVerificationError:
                remote_map = {}

        def _already_remote(artifact) -> bool:
            # Skip only on content equality (md5), never size alone: a rebuilt
            # manifest/checksum file differs from the remote copy at the same
            # size, and size-only skipping would wedge resume forever against
            # the md5 verification below. --force bypasses the skip entirely.
            if force:
                return False
            remote_file = remote_map.get(artifact.remote_name)
            if remote_file is None or _file_size(remote_file) != artifact.size:
                return False
            remote_md5 = getattr(remote_file, "md5", None)
            if remote_md5:
                return str(remote_md5).lower() == _md5_file(artifact.path)
            return True  # remote listing without md5: legacy size-only fallback

        pending = [artifact for artifact in bundle.artifacts if not _already_remote(artifact)]
        if remote_map and len(pending) < len(bundle.artifacts):
            self.logger.info(
                "Resuming %s: %d/%d files already remote with matching sizes, uploading %d",
                bundle.identifier,
                len(bundle.artifacts) - len(pending),
                len(bundle.artifacts),
                len(pending),
            )
        uploaded_files = 0
        if pending:
            self.logger.info(
                "Uploading %d files (%s) for %s",
                len(pending),
                human_bytes(sum(artifact.size for artifact in pending)),
                bundle.identifier,
            )
            uploaded_files = self._upload_pending_files(item, bundle, pending, upload_metadata)
        if pending and uploaded_files != len(pending):
            raise UploadError(
                f"archive.org accepted only {uploaded_files}/{len(pending)} files "
                f"for {bundle.identifier}; refusing to mark a partial upload complete"
            )

        if self.use_direct_put and uploaded_files:
            # Direct PUTs create the bucket without our metadata; set it
            # now that files exist so ownership checks can pass.
            self._ensure_item_created(bundle.identifier, upload_metadata)
        item = self._wait_for_owned_item(bundle.identifier, bundle.video_id)
        # Short grace only: if the listing hasn't caught up, park as
        # prepared (RemoteIndexingPendingError) and let the caller move on
        # to the next item instead of blocking on indexing. Verification
        # finishes later via finish_prepared_bundle — no files re-sent.
        grace = min(60, max(self.config.verify_poll_seconds, 1))
        self._hook("verifying", bundle, None)
        remote_files = self._wait_for_remote_files(item, bundle, timeout_seconds=grace)
        # Complete on listing+sizes (decided 2027-01-01): full checksum
        # verification runs in the runner's end-of-run sweep, so a lagging
        # checksum download can no longer block or fail uploads.
        return self._finalize_bundle(item, bundle, upload_metadata, remote_files, uploaded_files)

    def finish_prepared_bundle(
        self, bundle: ArchiveBundle, metadata: dict[str, Any]
    ) -> ArchiveResult:
        """Verify + finalize an item whose files were uploaded in an earlier
        pass (local status prepared). Waits properly for the remote
        listing; raises RemoteIndexingPendingError if it still lags."""
        self._validate_bundle(bundle)
        item = self._retry(
            "read item metadata",
            lambda: self._get_item(
                bundle.identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            ),
        )
        if not item.exists:
            return self.archive_bundle(bundle, metadata)
        self._assert_owned_item(item, bundle)
        upload_metadata = _clean_metadata({**metadata, "archive_status": "uploading"})
        # Listing lag under S3 overload routinely exceeds 10 minutes
        # (observed 25+ min); a 10-min verify window just re-parks forever.
        wait_timeout = max(self.config.verify_timeout_seconds, 1800)
        self._hook("verifying", bundle, None)
        remote_files = self._wait_for_remote_files(item, bundle, timeout_seconds=wait_timeout)
        # Listing+sizes complete (see archive_bundle); checksum sweep later.
        if _metadata_first((item.metadata or {}).get("archive_status")) == "complete":
            return ArchiveResult(
                identifier=bundle.identifier,
                item_url=self.item_url(bundle.identifier),
                status="already_complete",
                uploaded_files=0,
                remote_files=remote_files,
                total_size=bundle.total_size,
                manifest_sha256=(
                    bundle.manifest_artifact.sha256 if bundle.manifest_artifact else None
                ),
            )
        return self._finalize_bundle(item, bundle, upload_metadata, remote_files, 0)

    def _finalize_bundle(
        self,
        item: Any,
        bundle: ArchiveBundle,
        upload_metadata: dict[str, Any],
        remote_files: int,
        uploaded_files: int,
    ) -> ArchiveResult:
        self._modify_metadata(
            item,
            {
                **upload_metadata,
                "archive_status": "uploaded",
                "archive_uploaded_at": utc_iso(),
            },
        )
        self.logger.info("Requesting archive.org derive for %s", bundle.identifier)
        self._retry("request derive", lambda: item.derive(priority=0))
        complete_metadata = {
            **upload_metadata,
            "archive_status": "complete",
            "archive_completed_at": utc_iso(),
            "archive_manifest_sha256": (
                bundle.manifest_artifact.sha256 if bundle.manifest_artifact else ""
            ),
            "archive_checksums_sha256": (
                bundle.checksum_artifact.sha256 if bundle.checksum_artifact else ""
            ),
            "archive_file_count": str(len(bundle.artifacts)),
            "archive_total_bytes": str(bundle.total_size),
        }
        self._modify_metadata(item, complete_metadata)
        self.logger.info(
            "Archive complete: %s (%d remote files)",
            self.item_url(bundle.identifier),
            remote_files,
        )
        return ArchiveResult(
            identifier=bundle.identifier,
            item_url=self.item_url(bundle.identifier),
            status="complete",
            uploaded_files=uploaded_files,
            remote_files=remote_files,
            total_size=bundle.total_size,
            manifest_sha256=(bundle.manifest_artifact.sha256 if bundle.manifest_artifact else None),
        )

    def _upload_pending_files(self, item, bundle, pending, upload_metadata) -> int:
        """Upload files through a dynamically-gated thread pool.

        Unlike fixed waves there is no barrier: a freed slot immediately
        takes the next file, and the AIMD window (AdaptiveLimiter) decides
        how many may be in flight at once — ramping up while archive.org
        is quiet, halving on overload/transport failure. Largest files
        are submitted first so long uploads overlap instead of tailing.
        On failure, unstarted files are cancelled and the error
        propagates; the runner's backoff + resume skip whatever landed.
        """
        limiter = self._upload_limiter
        cancelled = threading.Event()

        def _task(artifact) -> int:
            inflight_key = (bundle.identifier, artifact.remote_name)
            with self._upload_gate:
                while self._upload_inflight >= limiter.current() and not cancelled.is_set():
                    self._upload_gate.wait(timeout=0.5)
                    self._check_inflight_alarms_locked()
                if cancelled.is_set():
                    raise _UploadCancelled
                self._upload_inflight += 1
                self._inflight_since[inflight_key] = time.monotonic()
                self._check_inflight_alarms_locked()
            started = time.monotonic()
            try:
                result = self._upload_one_file(item, bundle, artifact, upload_metadata)
            except ArchiveOverloadedError:
                limiter.on_overload()
                cancelled.set()
                raise
            except BaseException:
                cancelled.set()
                raise
            else:
                elapsed = time.monotonic() - started
                if _is_congested(elapsed, artifact.size):
                    limiter.on_overload()
                    self.logger.warning(
                        "Upload of %s is crawling (%.0fs/MiB); reducing concurrency to %d",
                        artifact.remote_name,
                        elapsed / max(artifact.size / (1024 * 1024), 0.001),
                        limiter.current(),
                    )
                else:
                    limiter.on_success()
                return result
            finally:
                with self._upload_gate:
                    self._upload_inflight -= 1
                    self._inflight_since.pop(inflight_key, None)
                    self._inflight_alarmed.discard(inflight_key)
                    self._check_inflight_alarms_locked()
                    self._upload_gate.notify_all()

        ordered = sorted(pending, key=lambda a: a.size, reverse=True)
        self.logger.debug(
            "Uploading %s: %d file(s), adaptive concurrency at %d (cap %d)",
            bundle.identifier,
            len(ordered),
            limiter.current(),
            self.config.upload_max_concurrency,
        )
        done = 0
        first_error: Exception | None = None
        with ThreadPoolExecutor(max_workers=max(1, len(ordered))) as pool:
            futures = {pool.submit(_task, artifact): artifact for artifact in ordered}
            for future in as_completed(futures):
                try:
                    done += future.result()
                except _UploadCancelled:
                    continue
                except ArchiveOverloadedError as exc:
                    if first_error is None:
                        first_error = exc
                    cancelled.set()
                    for other in futures:
                        other.cancel()
                except UploadError as exc:
                    if first_error is None:
                        first_error = exc
                    cancelled.set()
                    for other in futures:
                        other.cancel()
                except Exception as exc:  # defensive: never lose a worker error
                    if first_error is None:
                        first_error = UploadError(self._redact(exc))
                    cancelled.set()
                    for other in futures:
                        other.cancel()
        if first_error is not None:
            raise first_error
        return done

    def _put_status(self, item, bundle, artifact, upload_metadata) -> int:
        """Send one file; returns HTTP status. Direct S3 PUT when enabled
        (bypasses the library's process-global send lock that serializes
        all parallel uploads), legacy library upload otherwise."""
        if self.use_direct_put:
            return self._direct_put(bundle, artifact)
        uploaded = item.upload(
            [str(artifact.path)],
            metadata=dict(upload_metadata),  # per-call copy: waves run in threads
            access_key=self.credentials.access_key,
            secret_key=self.credentials.secret_key,
            checksum=True,
            verify=True,
            queue_derive=False,
            verbose=bool(
                sys.stderr
                and sys.stderr.isatty()
                and self.progress_bars
                and self.config.upload_max_concurrency <= 1
            ),
            retries=0,
            retries_sleep=self.config.upload_retries_sleep,
            # Read-gap timeout: abort when zero bytes flow for 300s.
            request_kwargs={
                "timeout": (30, 300)
                if self.config.upload_timeout_seconds >= 300
                else self.config.upload_timeout_seconds
            },
        )
        for response in uploaded:
            return getattr(response, "status_code", 200)
        return 0

    def _thread_session(self) -> requests.Session:
        session = getattr(self._tls, "session", None)
        if session is None:
            session = requests.Session()
            adapter = requests.adapters.HTTPAdapter(pool_connections=2, pool_maxsize=4)
            session.mount("https://", adapter)
            self._tls.session = session
        return session

    def _direct_put(self, bundle, artifact) -> int:
        """Stream one file straight to IA S3 with a hard total deadline
        and byte-progress reporting. Metadata is set later via the
        library (finalize path), so PUT headers stay minimal."""
        url = (
            f"https://s3.us.archive.org/{bundle.identifier}/{quote(artifact.remote_name, safe='')}"
        )
        deadline_s = _upload_deadline_seconds(artifact.size)
        headers = {
            "Authorization": (f"LOW {self.credentials.access_key}:{self.credentials.secret_key}"),
            "x-amz-auto-make-bucket": "1",
            "x-archive-queue-derive": "0",
            "Content-Length": str(artifact.size),
        }

        def _progress(sent: int) -> None:
            if self.file_progress_hook is not None:
                with contextlib.suppress(Exception):
                    self.file_progress_hook(
                        "file_progress", bundle.video_id, artifact.remote_name, sent
                    )

        with open(artifact.path, "rb") as handle:
            reader = _DeadlineReader(handle, deadline_s, _progress)
            try:
                response = self._thread_session().put(
                    url, data=reader, headers=headers, timeout=(30, 300)
                )
            except Exception:
                if reader.timed_out:
                    raise ArchiveOverloadedError(
                        f"{ARCHIVE_OVERLOADED_HELP} upload deadline exceeded for "
                        f"{artifact.remote_name} to {bundle.identifier} "
                        f"after {deadline_s:.0f}s ({reader.sent} bytes sent)"
                    ) from None
                raise
        if response.status_code in (200, 201):
            return response.status_code
        detail = (response.text or "")[:500]
        message = f"HTTP {response.status_code} uploading {artifact.remote_name}: {detail}"
        if response.status_code in (429, 500, 502, 503, 504) or is_archive_overloaded(message):
            raise ArchiveOverloadedError(
                f"{ARCHIVE_OVERLOADED_HELP} archive.org upload of "
                f"{artifact.remote_name} to {bundle.identifier} was rate-limited: {message}"
            )
        raise UploadError(message)

    def _ensure_item_created(self, identifier: str, upload_metadata) -> None:
        """For direct-PUT items: wait until the bucket exists, then set
        our metadata (PUTs alone create it with defaults)."""
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            item = self._get_item(
                identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            )
            if item.exists:
                self._modify_metadata(item, upload_metadata)
                return
            time.sleep(self.config.verify_poll_seconds)
        # Fall through: _wait_for_owned_item will surface the timeout.

    def _upload_one_file(self, item, bundle, artifact, upload_metadata) -> int:
        """Upload one file with the library's blind retries OFF.

        The library re-uploads the *whole* file on every internal retry —
        including when the PUT reached 100% and only the commit/queue step
        hit S3 overload (the 2026-12-30 "480p AV1 done, doing it again"
        failure). So: one library attempt, then check whether the file
        actually landed remotely before ever sending it again. Persistent
        overload raises ArchiveOverloadedError for the runner's backoff,
        whose resume pass then skips everything already remote.
        """
        self._hook("file_start", bundle, artifact)
        journal_entry = self._journal_entry(bundle, artifact)
        if journal_entry is not None:
            if self._remote_landed(bundle, artifact):
                self._hook("file_done", bundle, artifact)
                return 1
            if time.time() - journal_entry["sent_at"] < self.JOURNAL_EXPIRY_SECONDS:
                # Sent recently but listing lags: trust the journal briefly.
                self.logger.info(
                    "File %s recorded as sent (listing still lagging); skipping re-send",
                    artifact.remote_name,
                )
                self._hook("file_done", bundle, artifact)
                return 1
            # Journal entry is stale and the file never appeared: the
            # server lost it. Drop the entry and re-send for real.
            self.logger.warning(
                "Journal entry for %s expired without the file appearing remotely; re-sending",
                artifact.remote_name,
            )
            self._journal_forget_entry(bundle, artifact)
        # Listing lag: a file uploaded by a previous attempt may only
        # become visible some minutes later (S3 commit backlog). Re-check
        # right before sending each file, not just at bundle start.
        if self._remote_landed(bundle, artifact):
            self.logger.info("File %s already remote; skipping upload", artifact.remote_name)
            self._hook("file_done", bundle, artifact)
            return 1
        for attempt in range(2):
            responses: list[Any] = []
            error: Exception | None = None
            try:
                status = self._put_status(item, bundle, artifact, upload_metadata)
                responses = [SimpleNamespace(status_code=status)]
            except Exception as exc:  # library/transport raise assorted types
                error = exc
            if error is None and any(
                getattr(response, "status_code", 200) in (200, 201) for response in responses
            ):
                self._journal_record(bundle, artifact)
                self._hook("file_sent", bundle, artifact)
                self._hook("file_done", bundle, artifact)
                return 1
            if self._remote_landed(bundle, artifact):
                self.logger.info(
                    "File %s already remote despite the upload error; not re-uploading it",
                    artifact.remote_name,
                )
                self._hook("file_done", bundle, artifact)
                return 1
            overloaded = (error is not None and is_archive_overloaded(error)) or any(
                getattr(response, "status_code", None) in (429, 503) for response in responses
            )
            if overloaded:
                detail = self._redact(error) if error is not None else "429/503 response"
                raise ArchiveOverloadedError(
                    f"{ARCHIVE_OVERLOADED_HELP} archive.org upload of "
                    f"{artifact.remote_name} to {bundle.identifier} was "
                    f"rate-limited: {detail}"
                )
            if attempt == 0:
                self.logger.warning(
                    "Upload of %s to %s failed (%s); retrying the file once in %ds",
                    artifact.remote_name,
                    bundle.identifier,
                    self._redact(error) if error is not None else "no success response",
                    self.config.upload_retries_sleep,
                )
                if self.config.upload_retries_sleep > 0:
                    time.sleep(self.config.upload_retries_sleep)
                continue
            detail = self._redact(error) if error is not None else "no success response"
            raise UploadError(
                f"archive.org upload failed for {artifact.remote_name} to "
                f"{bundle.identifier}: {detail}"
            )
        return 0  # unreachable: loop returns or raises

    def _remote_landed(self, bundle, artifact) -> bool:
        """Fresh remote check: is this exact file already on archive.org?"""
        try:
            fresh = self._get_item(
                bundle.identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            )
            if not fresh.exists:
                return False
            remote_file = self._remote_file_map(fresh).get(artifact.remote_name)
            if remote_file is None or _file_size(remote_file) != artifact.size:
                return False
            remote_md5 = getattr(remote_file, "md5", None)
            if remote_md5:
                return str(remote_md5).lower() == _md5_file(artifact.path)
            return True  # listing without md5: size-only,
        except Exception:
            return False

    def add_to_collection(
        self,
        identifier: str,
        video_id: str,
        collection: str,
        *,
        keep_existing: bool = True,
    ) -> bool:
        item = self._retry(
            "read item metadata",
            lambda: self._get_item(
                identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            ),
        )
        if not item.exists:
            raise UploadError(f"archive.org item does not exist: {identifier}")
        metadata = item.metadata or {}
        youtube_id = _metadata_first(metadata.get("youtube_id"))
        if youtube_id != video_id:
            raise ItemCollisionError(
                f"archive.org item {identifier} identifies {youtube_id!r}, not {video_id!r}"
            )
        current_raw = metadata.get("collection")
        if isinstance(current_raw, list):
            current = [str(value) for value in current_raw if str(value).strip()]
        elif isinstance(current_raw, str) and current_raw.strip():
            current = [current_raw]
        else:
            current = []
        if keep_existing:
            updated = [*current]
            if collection not in updated:
                updated.append(collection)
        else:
            updated = [collection]
        if updated == current:
            return False
        self._modify_metadata(item, {"collection": updated})
        return True

    def remote_state(self, identifier: str, video_id: str) -> RemoteState:
        item = self._retry(
            "read item metadata",
            lambda: self._get_item(
                identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            ),
        )
        if not item.exists:
            return RemoteState(
                identifier=identifier,
                exists=False,
                owned=False,
                complete=False,
                youtube_id=None,
                item_url=self.item_url(identifier),
            )
        metadata = item.metadata or {}
        youtube_id = _metadata_first(metadata.get("youtube_id"))
        complete = _metadata_first(metadata.get("archive_status")) == "complete"
        return RemoteState(
            identifier=identifier,
            exists=True,
            owned=youtube_id == video_id,
            complete=complete,
            youtube_id=youtube_id,
            item_url=self.item_url(identifier),
        )

    def verify_remote_item(
        self, identifier: str, video_id: str, *, wait_timeout: int | None = None
    ) -> ArchiveResult:
        item = self._retry(
            "read item metadata",
            lambda: self._get_item(
                identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            ),
        )
        if not item.exists:
            raise UploadVerificationError(f"archive.org item does not exist: {identifier}")
        metadata = item.metadata or {}
        remote_youtube_id = _metadata_first(metadata.get("youtube_id"))
        if remote_youtube_id != video_id:
            raise UploadVerificationError(
                f"archive.org item {identifier} identifies {remote_youtube_id!r}, not {video_id!r}"
            )
        if _metadata_first(metadata.get("archive_status")) != "complete":
            raise UploadVerificationError(f"archive.org item {identifier} is not complete")
        manifest_hash = _metadata_first(metadata.get("archive_manifest_sha256"))
        if not manifest_hash:
            raise UploadVerificationError(
                f"archive.org item {identifier} has no stored manifest hash"
            )
        manifest_bytes = self._download_remote_file(
            identifier, "archive-manifest.json", max_bytes=16 * 1024 * 1024
        )
        actual_manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
        if actual_manifest_hash != manifest_hash:
            raise UploadVerificationError(f"archive manifest hash mismatch for {identifier}")
        try:
            manifest = json.loads(manifest_bytes)
        except json.JSONDecodeError as exc:
            raise UploadVerificationError(
                f"Remote archive manifest is invalid JSON for {identifier}"
            ) from exc
        files = manifest.get("files") if isinstance(manifest, dict) else None
        if not isinstance(files, list) or not files:
            raise UploadVerificationError(
                f"Remote archive manifest lists no files for {identifier}"
            )
        expected: dict[str, int] = {}
        expected_md5: dict[str, str] = {}
        for entry in files:
            if not isinstance(entry, dict):
                raise UploadVerificationError(f"Invalid manifest file entry for {identifier}")
            name = entry.get("name")
            size = entry.get("size")
            if not isinstance(name, str) or not isinstance(size, int):
                raise UploadVerificationError(f"Invalid manifest file entry for {identifier}")
            expected[name] = size
            if isinstance(entry.get("md5"), str) and entry["md5"]:
                expected_md5[name] = entry["md5"].lower()
        remote_files = self._wait_for_expected_files(
            item, identifier, expected, timeout_seconds=wait_timeout
        )
        if expected_md5:
            # Payload proof: archive.org's per-file MD5s vs the manifest's.
            try:
                item.refresh(request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT})
                remote_map = self._remote_file_map(item)
            except Exception as exc:
                raise UploadVerificationError(
                    f"Could not list remote files for {identifier}: {self._redact(exc)}"
                ) from exc
            for name, md5 in expected_md5.items():
                remote_file = remote_map.get(name)
                remote_md5 = getattr(remote_file, "md5", None) if remote_file else None
                if remote_md5 and str(remote_md5).lower() != md5:
                    raise UploadVerificationError(f"Remote md5 differs for {name} in {identifier}")
        checksum_bytes = self._download_remote_file(
            identifier, "SHA256SUMS", max_bytes=4 * 1024 * 1024
        )
        checksum_entry = manifest.get("checksum_file") if isinstance(manifest, dict) else None
        if not isinstance(checksum_entry, dict):
            raise UploadVerificationError(
                f"Remote manifest has no checksum metadata for {identifier}"
            )
        expected_checksum_hash = checksum_entry.get("sha256")
        actual_checksum_hash = hashlib.sha256(checksum_bytes).hexdigest()
        if actual_checksum_hash != expected_checksum_hash:
            raise UploadVerificationError(f"Remote SHA256SUMS hash mismatch for {identifier}")
        metadata_checksum_hash = _metadata_first(metadata.get("archive_checksums_sha256"))
        if metadata_checksum_hash and metadata_checksum_hash != actual_checksum_hash:
            raise UploadVerificationError(f"Item metadata checksum hash differs for {identifier}")
        return ArchiveResult(
            identifier=identifier,
            item_url=self.item_url(identifier),
            status="verified",
            uploaded_files=0,
            remote_files=remote_files,
            total_size=sum(expected.values()),
            manifest_sha256=manifest_hash,
        )

    def remote_files_ok(self, identifier: str) -> bool:
        """True only when the remote listing matches the item's manifest
        (names, sizes, and per-file MD5s where recorded). Used before
        trusting a remote ``archive_status=complete`` flag: a still-
        complete flag on a corrupted/incomplete item must fall through
        to the repair upload path, never straight to local complete."""
        try:
            item = self._get_item(
                identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            )
            if not item.exists:
                return False
            manifest_bytes = self._download_remote_file(
                identifier, "archive-manifest.json", max_bytes=16 * 1024 * 1024
            )
            manifest = json.loads(manifest_bytes)
            remote_map = self._remote_file_map(item)
        except Exception:
            return False
        files = manifest.get("files") if isinstance(manifest, dict) else None
        if not isinstance(files, list) or not files:
            return False
        for entry in files:
            if not isinstance(entry, dict):
                return False
            remote_file = remote_map.get(str(entry.get("name") or ""))
            if remote_file is None or _file_size(remote_file) != entry.get("size"):
                return False
            expected_md5 = entry.get("md5")
            remote_md5 = getattr(remote_file, "md5", None)
            if expected_md5 and remote_md5 and str(remote_md5).lower() != str(expected_md5).lower():
                return False
        return True

    def verify_bundle(self, bundle: ArchiveBundle) -> ArchiveResult:
        item = self._retry(
            "read item metadata",
            lambda: self._get_item(
                bundle.identifier,
                config=self._ia_config,
                request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
            ),
        )
        if not item.exists:
            raise UploadVerificationError(f"archive.org item does not exist: {bundle.identifier}")
        self._assert_owned_item(item, bundle)
        remote_files = self._wait_for_remote_files(item, bundle)
        self._verify_remote_checksums(item, bundle)
        metadata = item.metadata or {}
        if _metadata_first(metadata.get("archive_status")) != "complete":
            raise UploadVerificationError(
                f"archive.org item {bundle.identifier} is not marked complete"
            )
        expected_manifest = bundle.manifest_artifact.sha256 if bundle.manifest_artifact else None
        remote_manifest = _metadata_first(metadata.get("archive_manifest_sha256"))
        if expected_manifest and remote_manifest != expected_manifest:
            raise UploadVerificationError(f"archive manifest hash mismatch for {bundle.identifier}")
        return ArchiveResult(
            identifier=bundle.identifier,
            item_url=self.item_url(bundle.identifier),
            status="verified",
            uploaded_files=0,
            remote_files=remote_files,
            total_size=bundle.total_size,
            manifest_sha256=expected_manifest,
        )

    def _wait_for_owned_item(
        self,
        identifier: str,
        video_id: str,
        *,
        timeout_seconds: int = 180,
    ) -> Any:
        deadline = time.monotonic() + timeout_seconds
        last_state = "not found"
        while True:
            try:
                item = self._get_item(
                    identifier,
                    config=self._ia_config,
                    request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT},
                )
            except Exception as exc:
                last_state = f"metadata read failed: {self._redact(exc)}"
            else:
                if item.exists:
                    youtube_id = _metadata_first((item.metadata or {}).get("youtube_id"))
                    if youtube_id == video_id:
                        return item
                    if youtube_id is not None:
                        raise ItemCollisionError(
                            f"archive.org identifier collision: {identifier} identifies "
                            f"{youtube_id!r}, not {video_id!r}"
                        )
                    last_state = "item exists but youtube_id metadata is not visible yet"
                else:
                    last_state = "item not found yet"
            if time.monotonic() >= deadline:
                raise UploadError(
                    f"Timed out waiting for archive.org item {identifier}: {last_state}"
                )
            self.logger.info("Waiting for archive.org item %s: %s", identifier, last_state)
            time.sleep(self.config.verify_poll_seconds)

    def _assert_owned_item(self, item: Any, bundle: ArchiveBundle) -> None:
        metadata = item.metadata or {}
        youtube_id = _metadata_first(metadata.get("youtube_id"))
        identifier = _metadata_first(metadata.get("identifier")) or item.identifier
        if youtube_id != bundle.video_id:
            raise ItemCollisionError(
                f"archive.org identifier collision: {bundle.identifier} exists but does "
                f"not identify YouTube video {bundle.video_id} (found {youtube_id!r})"
            )
        if identifier != bundle.identifier:
            raise ItemCollisionError(
                f"archive.org returned identifier {identifier!r} for {bundle.identifier!r}"
            )

    def _remote_is_complete(self, item: Any, bundle: ArchiveBundle) -> bool:
        metadata = item.metadata or {}
        if _metadata_first(metadata.get("archive_status")) != "complete":
            return False
        try:
            # Default wait (30-min floor inside _wait_for_expected_files):
            # IA indexing routinely lags far behind a finished upload.
            self._wait_for_remote_files(item, bundle)
            self._verify_remote_checksums(item, bundle)
        except RemoteIndexingPendingError:
            raise  # listing still catching up; park, don't "repair" by re-upload
        except UploadVerificationError:
            self.logger.warning(
                "Item %s is marked complete but remote files need repair",
                bundle.identifier,
            )
            return False
        return True

    def _wait_for_remote_files(
        self,
        item: Any,
        bundle: ArchiveBundle,
        *,
        timeout_seconds: int | None = None,
    ) -> int:
        expected = {artifact.remote_name: artifact.size for artifact in bundle.artifacts}
        return self._wait_for_expected_files(
            item,
            bundle.identifier,
            expected,
            timeout_seconds=timeout_seconds,
        )

    def _wait_for_expected_files(
        self,
        item: Any,
        identifier: str,
        expected: dict[str, int],
        *,
        timeout_seconds: int | None = None,
    ) -> int:
        # Floor of 30 min on the default path: under S3 overload the remote
        # listing routinely lags uploads by far longer than the old 10-min
        # verify window, which turned successful uploads into failures.
        effective_timeout = (
            timeout_seconds
            if timeout_seconds is not None
            else max(self.config.verify_timeout_seconds, 1800)
        )
        deadline = time.monotonic() + effective_timeout
        last_problem = "remote item has not indexed the uploaded files yet"
        while True:
            try:
                item.refresh(request_kwargs={"timeout": DEFAULT_REQUEST_TIMEOUT})
                remote = self._remote_file_map(item)
                missing: list[str] = []
                mismatched: list[str] = []
                for name, size in expected.items():
                    remote_file = remote.get(name)
                    if remote_file is None:
                        missing.append(name)
                    elif _file_size(remote_file) != size:
                        mismatched.append(f"{name} ({_file_size(remote_file)} != {size})")
                if not missing and not mismatched:
                    return len(remote)
                details = []
                if missing:
                    details.append(f"missing={missing[:5]}")
                if mismatched:
                    details.append(f"size_mismatch={mismatched[:5]}")
                last_problem = "; ".join(details)
            except Exception as exc:
                last_problem = f"remote file listing failed: {self._redact(exc)}"
            if time.monotonic() >= deadline:
                raise RemoteIndexingPendingError(
                    f"Timed out waiting for remote files for {identifier}: {last_problem} "
                    "(uploaded files are safe; verification resumes next run)"
                )
            self.logger.info(
                "Waiting for archive.org indexing of %s: %s",
                identifier,
                last_problem,
            )
            time.sleep(self.config.verify_poll_seconds)

    def _verify_remote_checksums(self, item: Any, bundle: ArchiveBundle) -> None:
        checksum_artifact = bundle.checksum_artifact
        if checksum_artifact is None:
            raise UploadVerificationError("Local bundle has no SHA256SUMS artifact")
        remote_checksum = self._download_remote_file(
            bundle.identifier, checksum_artifact.remote_name, max_bytes=4 * 1024 * 1024
        )
        local_checksum = checksum_artifact.path.read_bytes()
        if remote_checksum != local_checksum:
            raise UploadVerificationError(
                f"Remote SHA256SUMS differs from the local file for {bundle.identifier}"
            )
        manifest_artifact = bundle.manifest_artifact
        if manifest_artifact is None:
            raise UploadVerificationError("Local bundle has no archive manifest")
        remote_manifest = self._download_remote_file(
            bundle.identifier, manifest_artifact.remote_name, max_bytes=16 * 1024 * 1024
        )
        if hashlib.sha256(remote_manifest).hexdigest() != manifest_artifact.sha256:
            raise UploadVerificationError(
                f"Remote archive manifest hash differs for {bundle.identifier}"
            )
        remote_meta_hash = _metadata_first((item.metadata or {}).get("archive_manifest_sha256"))
        if remote_meta_hash and remote_meta_hash != manifest_artifact.sha256:
            raise UploadVerificationError(
                f"Item metadata manifest hash differs for {bundle.identifier}"
            )
        remote_checksum_meta = _metadata_first(
            (item.metadata or {}).get("archive_checksums_sha256")
        )
        if remote_checksum_meta and remote_checksum_meta != checksum_artifact.sha256:
            raise UploadVerificationError(
                f"Item metadata checksum hash differs for {bundle.identifier}"
            )
        # Payload check: IA lists a per-file md5 for every remote file.
        # Comparing SHA256SUMS alone would bless a same-size corrupted payload.
        remote_files = self._remote_file_map(item)
        for artifact in bundle.artifacts:
            remote_file = remote_files.get(artifact.remote_name)
            remote_md5 = getattr(remote_file, "md5", None) if remote_file is not None else None
            if remote_md5 and str(remote_md5).lower() != _md5_file(artifact.path):
                raise UploadVerificationError(
                    f"Remote md5 differs for {artifact.remote_name} in {bundle.identifier}"
                )
        self.logger.info("Verified remote checksums for %s", bundle.identifier)

    def _download_remote_file(self, identifier: str, name: str, *, max_bytes: int) -> bytes:
        url = SCRIPT_URL.format(identifier=quote(identifier), name=quote(name))
        last_error: Exception | None = None
        for attempt in range(1, 4):
            try:
                with self.http.get(
                    url,
                    timeout=(30, 180),
                    allow_redirects=True,
                    stream=True,
                ) as response:
                    response.raise_for_status()
                    chunks: list[bytes] = []
                    total = 0
                    for chunk in response.iter_content(1024 * 128):
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > max_bytes:
                            raise UploadVerificationError(
                                f"Remote file {name} exceeded {max_bytes} bytes"
                            )
                        chunks.append(chunk)
                    return b"".join(chunks)
            except UploadVerificationError:
                raise
            except requests.RequestException as exc:
                last_error = exc
                if attempt < 3:
                    self.logger.warning(
                        "Remote download of %s failed (attempt %d/3): %s",
                        name,
                        attempt,
                        exc,
                    )
                    time.sleep(5 * attempt)
        raise UploadVerificationError(
            f"Could not download remote {name} for {identifier}: {self._redact(last_error)}"
        )

    def _modify_metadata(self, item: Any, metadata: dict[str, Any]) -> None:
        cleaned = _clean_metadata(metadata)
        self._retry(
            "update item metadata",
            lambda: item.modify_metadata(
                cleaned,
                access_key=self.credentials.access_key,
                secret_key=self.credentials.secret_key,
                request_kwargs={"timeout": 120},
            ),
        )

    def _retry(self, label: str, function: Callable[[], Any]) -> Any:
        last_error: Exception | None = None
        for attempt in range(1, 4):
            try:
                return function()
            except (ItemCollisionError, UploadVerificationError):
                raise
            except Exception as exc:
                last_error = exc
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if status in (429, 502, 503, 504):
                    raise ArchiveOverloadedError(
                        f"{ARCHIVE_OVERLOADED_HELP} archive.org failed to {label} "
                        f"(HTTP {status}): {self._redact(exc)}"
                    ) from exc
                if status in (401, 403):
                    raise UploadError(
                        f"archive.org authentication failed while trying to {label}: "
                        f"{self._redact(exc)}"
                    ) from exc
                if _is_auth_error(exc):
                    raise UploadError(
                        f"archive.org authentication failed while trying to {label}: "
                        f"{self._redact(exc)}"
                    ) from exc
                if is_archive_overloaded(exc):
                    raise ArchiveOverloadedError(
                        f"{ARCHIVE_OVERLOADED_HELP} archive.org failed to {label}: "
                        f"{self._redact(exc)}"
                    ) from exc
                if attempt >= 3:
                    break
                sleep_seconds = min(30 * attempt, 120)
                self.logger.warning(
                    "archive.org %s failed (attempt %d/3): %s; retrying in %ds",
                    label,
                    attempt,
                    self._redact(exc),
                    sleep_seconds,
                )
                time.sleep(sleep_seconds)
        raise UploadError(
            f"archive.org failed to {label}: {self._redact(last_error)}"
        ) from last_error

    def _validate_bundle(self, bundle: ArchiveBundle) -> None:
        if not bundle.identifier.startswith(f"{self.config.identifier_prefix}-"):
            raise UploadError(
                f"Bundle identifier {bundle.identifier!r} does not start with "
                f"{self.config.identifier_prefix!r}"
            )
        names: set[str] = set()
        for artifact in bundle.artifacts:
            if artifact.remote_name in names:
                raise UploadError(f"Duplicate remote filename: {artifact.remote_name}")
            names.add(artifact.remote_name)
            if "/" in artifact.remote_name or "\\" in artifact.remote_name:
                raise UploadError(f"Unsafe remote filename requested: {artifact.remote_name!r}")
            if not artifact.path.is_file():
                raise UploadError(f"Local artifact disappeared: {artifact.path}")
        if bundle.checksum_artifact is None:
            raise UploadError("Bundle is missing SHA256SUMS")
        if bundle.manifest_artifact is None:
            raise UploadError("Bundle is missing archive-manifest.json")

    def _remote_file_map(self, item: Any) -> dict[str, Any]:
        try:
            files = list(item.get_files())
        except Exception as exc:
            raise UploadVerificationError(
                f"Could not list remote files for {item.identifier}: {self._redact(exc)}"
            ) from exc
        return {str(file.name): file for file in files}


def _md5_file(path) -> str:
    return md5_file(path)  # cached in utils: identical (path, size, mtime) metadata


def collection_exists(
    identifier: str,
    *,
    session: requests.Session | None = None,
) -> bool:
    client = session or requests
    last_error: Exception | None = None
    for attempt in range(1, 4):
        try:
            response = client.get(
                METADATA_URL.format(identifier=quote(identifier)),
                timeout=(30, 60),
            )
            if response.status_code == 404:
                return False
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                return False
            metadata = payload.get("metadata")
            if not isinstance(metadata, dict):
                return False
            return bool(payload.get("is_collection") or metadata.get("mediatype") == "collection")
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < 3:
                time.sleep(5 * attempt)
    raise UploadError(
        redact(f"Could not check archive.org collection {identifier!r}: {last_error}", [])
    ) from last_error


def _file_size(file: Any) -> int:
    value = getattr(file, "size", None)
    if value is None and isinstance(getattr(file, "metadata", None), dict):
        value = file.metadata.get("size")
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _metadata_first(value: Any) -> str | None:
    if isinstance(value, list):
        return str(value[0]) if value else None
    if value is None:
        return None
    return str(value)


def _clean_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in metadata.items():
        if value is None:
            continue
        if isinstance(value, str) and not value.strip():
            continue
        if isinstance(value, (list, tuple)):
            cleaned = [str(item) for item in value if item is not None and str(item).strip()]
            if cleaned:
                result[key] = cleaned
            continue
        result[key] = value
    return result


def _is_auth_error(exc: Exception) -> bool:
    name = type(exc).__name__.lower()
    text = str(exc).lower()
    return "auth" in name or "authentication" in text or "access key" in text or "secret" in text
