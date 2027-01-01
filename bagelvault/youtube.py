# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import contextlib
import importlib.util
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from queue import Empty, Queue
from typing import Any
from urllib.parse import urlparse

import requests

from .config import AppConfig, validate_cookie_browser
from .errors import (
    DownloadError,
    EnumerationError,
    VideoLiveError,
    VideoUnavailableError,
    VideoUpcomingError,
    YouTubeBlockedError,
)
from .logging_utils import redact
from .net import NO_WINDOW, progress
from .utils import atomic_write_bytes, utc_iso

WATCH_URL = "https://www.youtube.com/watch?v={video_id}"

# Strong session-wide refusal markers: bot check / captcha / throttling on
# metadata, or undecryptable browser cookies. These fail for every video,
# so the runner stops instead of burning one attempt per video (2026-12-30
# field failure: 58x media 403 + 3x sign-in bot-check in one 100-video
# batch). Deliberately NOT "sign in to confirm" alone (age gates say that
# too) and NOT a bare 403 (can be one bad format/client): media-download
# 403s are corroborated across distinct videos before they stop a batch.
AUTH_BLOCK_MARKERS = (
    "not a bot",
    "failed to decrypt",
    "http error 429",
    "too many requests",
    "captcha",
)

MEDIA_FORBIDDEN_MARKERS = (
    "http error 403",
    "403: forbidden",
    "403 forbidden",
)

BLOCKED_HELP = (
    "YouTube is blocking unauthenticated requests from this IP (bot check / "
    "HTTP 403 / 429). Stopping this batch; remaining videos keep their attempts. "
    "Fix: log in to YouTube in a browser, export a cookies.txt and set "
    "cookies_file in config.local.toml (or YT_COOKIES_FILE), or set "
    "cookies_from_browser to that browser (firefox/edge; Chrome usually "
    "fails DPAPI decryption, use cookies.txt there), then rerun. Videos "
    "failed by earlier blocked runs: reset-failed."
)


def is_youtube_auth_blocked(text: str) -> bool:
    lowered = text.lower()
    return any(marker in lowered for marker in AUTH_BLOCK_MARKERS)


def is_media_forbidden(text: str) -> bool:
    lowered = text.lower()
    return any(marker in lowered for marker in MEDIA_FORBIDDEN_MARKERS)


EMPTY_TAB_MARKERS = (
    "does not have a",
    "does not have any",
    "there are no",
    "no videos",
    "http error 404",
    "not found",
)


@dataclass(frozen=True)
class ChannelEntry:
    video_id: str
    title: str
    url: str
    tab: str
    duration: int | None = None
    upload_date: str | None = None


@dataclass(frozen=True)
class ChannelSnapshot:
    channel_id: str | None
    title: str
    description: str
    url: str
    entries: tuple[ChannelEntry, ...]
    captured_at: str
    follower_count: int | None = None


@dataclass(frozen=True)
class AuxiliaryFiles:
    thumbnail: Path | None
    subtitles: tuple[Path, ...]
    warnings: tuple[str, ...]


class YtDlpClient:
    def __init__(self, config: AppConfig, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.command = self._find_command()
        self._http_lock = threading.Lock()  # requests.Session is not thread-safe
        self._dl_local = threading.local()
        # Optional download progress hook: fn(video_id, filename, pct).
        self.download_progress_hook = None
        self.http = requests.Session()
        self.http.headers.update(
            {
                "User-Agent": (
                    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
                )
            }
        )
        # Distinct videos whose media download 403'd this session; a second
        # distinct video corroborates an IP-wide block (see download_format).
        self._forbidden_videos: set[str] = set()
        # Anonymous-first ("real user"): cookies are sent only after
        # anonymous requests are blocked, unless config opts out.
        self._auth_configured = bool(config.cookies_from_browser or config.cookies_file)
        self._use_auth = self._auth_configured and not config.anonymous_first

    def _can_escalate(self) -> bool:
        return self._auth_configured and not self._use_auth

    def _escalate_to_auth(self, reason: str) -> None:
        self._use_auth = True
        self.logger.warning(
            "YouTube blocked anonymous requests (%s); retrying with the "
            "configured cookies for the rest of this session",
            reason,
        )

    def _find_command(self) -> list[str]:
        if importlib.util.find_spec("yt_dlp") is not None:
            return [sys.executable, "-m", "yt_dlp"]
        binary = shutil.which("yt-dlp")
        if binary:
            return [binary]
        raise EnumerationError(
            "yt-dlp is not installed. Install requirements.txt in the active Python environment."
        )

    def base_args(self) -> list[str]:
        args = [
            *self.command,
            "--ignore-config",
            "--no-warnings",
            "--socket-timeout",
            str(self.config.socket_timeout),
            "--retries",
            str(self.config.ytdlp_retries),
            "--extractor-retries",
            "3",
            "--no-mtime",
        ]
        # Config validation guarantees at most one auth source and an
        # allowlisted browser name; re-validate here so a dataclass-replaced
        # config can never smuggle extra yt-dlp arguments via this value.
        browser = validate_cookie_browser(self.config.cookies_from_browser)
        if self._use_auth and browser:
            args.extend(["--cookies-from-browser", browser])
        elif self._use_auth and self.config.cookies_file:
            args.extend(["--cookies", str(self.config.cookies_file)])
        if self.config.ytdlp_extractor_args:
            for token in self.config.ytdlp_extractor_args.split(" "):
                args.extend(["--extractor-args", token])
        return args

    def version(self) -> str:
        result = self._run([*self.command, "--version"], timeout=60)
        if result.returncode != 0:
            raise EnumerationError(f"Could not run yt-dlp: {result.stderr.strip()}")
        return result.stdout.strip()

    def list_channel(self) -> ChannelSnapshot:
        entries: dict[str, ChannelEntry] = {}
        channel_metadata: dict[str, Any] = {}
        errors: list[str] = []
        base_url = self.config.channel_url.rstrip("/")
        for tab in self.config.tabs:
            tab_url = f"{base_url}/{tab}"
            self.logger.info("Listing %s", tab_url)
            try:
                payload = self._extract_json(["--flat-playlist", "--dump-single-json", tab_url])
            except YouTubeBlockedError:
                raise  # session-wide: every other tab will fail the same way
            except EnumerationError as exc:
                message = str(exc)
                if any(marker in message.lower() for marker in EMPTY_TAB_MARKERS):
                    self.logger.warning("Skipping empty or unavailable tab %s: %s", tab, message)
                    continue
                errors.append(f"{tab}: {message}")
                continue
            if not channel_metadata:
                channel_metadata = {
                    key: payload.get(key)
                    for key in (
                        "id",
                        "channel",
                        "channel_id",
                        "title",
                        "description",
                        "uploader",
                        "uploader_id",
                        "channel_follower_count",
                    )
                    if payload.get(key) is not None
                }
            raw_entries = payload.get("entries") or []
            for item in raw_entries:
                if not isinstance(item, dict):
                    continue
                video_id = item.get("id")
                if not isinstance(video_id, str) or not re.fullmatch(
                    r"[A-Za-z0-9_-]{11}", video_id
                ):
                    continue
                title = str(item.get("title") or "").strip()
                duration = item.get("duration")
                if isinstance(duration, float):
                    duration = (
                        int(duration) if duration == duration and duration != float("inf") else None
                    )
                if not isinstance(duration, int) or isinstance(duration, bool):
                    duration = None
                upload_date = item.get("upload_date")
                if not isinstance(upload_date, str) or not re.fullmatch(r"\d{8}", upload_date):
                    upload_date = None
                entries.setdefault(
                    video_id,
                    ChannelEntry(
                        video_id=video_id,
                        title=title,
                        url=WATCH_URL.format(video_id=video_id),
                        tab=tab,
                        duration=duration,
                        upload_date=upload_date,
                    ),
                )
        if errors and not entries:
            raise EnumerationError("; ".join(errors))
        for error in errors:
            self.logger.warning("One channel tab failed: %s", error)
        channel_id = str(channel_metadata.get("channel_id") or channel_metadata.get("id") or "")
        if channel_id and channel_id != self.config.channel_id:
            raise EnumerationError(
                f"Channel ID mismatch: expected {self.config.channel_id}, got {channel_id}"
            )
        if not entries:
            raise EnumerationError("No videos were found in the configured channel tabs")
        follower_count = channel_metadata.get("channel_follower_count")
        if isinstance(follower_count, bool) or not isinstance(follower_count, int):
            follower_count = None
        snapshot = ChannelSnapshot(
            channel_id=channel_id or None,
            title=str(
                channel_metadata.get("channel")
                or channel_metadata.get("uploader")
                or channel_metadata.get("title")
                or ""
            ),
            description=str(channel_metadata.get("description") or ""),
            url=self.config.channel_url,
            entries=tuple(entries.values()),
            captured_at=utc_iso(),
            follower_count=follower_count,
        )
        self.logger.info("Discovered %d unique public videos", len(snapshot.entries))
        return snapshot

    def fetch_video_info(self, video_id: str) -> dict[str, Any]:
        url = WATCH_URL.format(video_id=video_id)
        info = self._extract_json(["--no-playlist", "-J", url])
        actual_id = info.get("id")
        if actual_id != video_id:
            raise VideoUnavailableError(
                f"yt-dlp returned video {actual_id!r} while requesting {video_id!r}"
            )
        channel_id = info.get("channel_id")
        if channel_id and channel_id != self.config.channel_id:
            raise VideoUnavailableError(
                f"Video {video_id} belongs to channel {channel_id}, not the configured channel"
            )
        live_status = str(info.get("live_status") or "")
        if info.get("is_live") or live_status == "is_live":
            raise VideoLiveError(f"Video {video_id} is currently live; deferring it")
        if live_status == "is_upcoming":
            raise VideoUpcomingError(f"Video {video_id} is an upcoming premiere or stream")
        availability = str(info.get("availability") or "public")
        if availability not in {"public", "unlisted"}:
            raise VideoUnavailableError(
                f"Video {video_id} is not publicly available (availability={availability})"
            )
        if info.get("duration") is None:
            self.logger.warning("Video %s has no duration in yt-dlp metadata", video_id)
        if not isinstance(info.get("description"), str):
            info["description"] = ""
        return info

    def download_format(
        self,
        video_id: str,
        format_id: str,
        output_path: Path,
        *,
        expected_ext: str | None = None,
    ) -> Path:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        # No "exists => complete" shortcut: let yt-dlp --continue verify or
        # resume the file itself. A truncated file with a valid header must
        # never be trusted on size alone (artifacts re-probes duration too).
        url = WATCH_URL.format(video_id=video_id)

        def _args() -> list[str]:
            return [
                *self.base_args(),
                "--no-playlist",
                "--continue",
                "--fragment-retries",
                str(self.config.fragment_retries),
                "--concurrent-fragments",
                str(self.config.concurrent_fragments),
                "--no-write-info-json",
                "--no-write-subs",
                "--no-write-auto-subs",
                "--no-write-thumbnail",
                "--newline",
                "--progress",
                "--progress-template",
                "download:PB %(progress._percent_str)s",
                "-f",
                format_id,
                "-o",
                str(output_path),
                url,
            ]

        self.logger.info("Downloading %s format %s to %s", video_id, format_id, output_path.name)
        self._dl_local.context = (video_id, output_path.name)
        part_cleaned = False
        forbidden_retried = False
        for _attempt in range(4):
            args = _args()
            result = self._run_with_progress(args, output_path.name)
            if result.returncode == 0:
                break
            # Scan the full stderr for markers (tail only for stored detail).
            strong_block = is_youtube_auth_blocked(result.stderr)
            forbidden = is_media_forbidden(result.stderr)
            if (strong_block or forbidden) and self._can_escalate():
                self._escalate_to_auth("media download blocked")
                continue  # one retry with cookies (fresh args and URLs)
            if forbidden and not strong_block and not forbidden_retried:
                # A lone format 403 is often a stale/expiring googlevideo
                # URL for that one format, not a session block (seen in
                # the field after other formats of the same video had
                # succeeded). Retry once with a fresh extraction/URL.
                forbidden_retried = True
                self.logger.warning(
                    "Format %s for %s returned HTTP 403; retrying once with fresh URL",
                    format_id,
                    video_id,
                )
                continue
            if not part_cleaned and _is_corrupt_part_error(result.stderr):
                # A killed/interrupted download can leave fragment sidecars
                # inconsistent ("...video-230.mp4.part-Frag62: No such file
                # or directory", seen in the field). Drop the sidecars and
                # retry the format once from a clean slate instead of
                # failing this video on every resume.
                part_cleaned = True
                _cleanup_part_sidecars(output_path)
                self.logger.warning(
                    "Corrupt .part sidecars for %s format %s removed; retrying cleanly",
                    video_id,
                    format_id,
                )
                continue
            detail = _sanitize_warning(redact(_tail(result.stderr), self._secrets()))
            if strong_block:
                blocked = True
            elif forbidden:
                self._forbidden_videos.add(video_id)
                blocked = len(self._forbidden_videos) >= 2
            else:
                blocked = False
            if blocked:
                raise YouTubeBlockedError(
                    f"{BLOCKED_HELP} yt-dlp failed for {video_id} format {format_id}: {detail}"
                )
            raise DownloadError(f"yt-dlp failed for {video_id} format {format_id}: {detail}")
        # A successful download of THIS video proves it is not blocked:
        # drop only its own corroboration entry (other download workers'
        # entries must survive; a global clear raced them).
        self._forbidden_videos.discard(video_id)
        candidates = [output_path]
        if expected_ext:
            candidates.append(output_path.with_suffix(f".{expected_ext}"))
        for candidate in candidates:
            if candidate.exists() and candidate.stat().st_size > 0:
                return candidate
        raise DownloadError(
            f"yt-dlp reported success but no output exists for {video_id} format {format_id}"
        )

    def download_auxiliary(self, info: dict[str, Any], destination: Path) -> AuxiliaryFiles:
        destination.mkdir(parents=True, exist_ok=True)
        video_id = str(info.get("id") or "")
        warnings: list[str] = []
        thumbnail = self._download_thumbnail(info, destination, warnings)
        subtitles = self._download_subtitles(info, destination, warnings)
        if not video_id:
            warnings.append("Missing video ID while downloading auxiliary files")
        return AuxiliaryFiles(
            thumbnail=thumbnail,
            subtitles=tuple(subtitles),
            warnings=tuple(warnings),
        )

    def _download_thumbnail(
        self,
        info: dict[str, Any],
        destination: Path,
        warnings: list[str],
    ) -> Path | None:
        thumbnails = [item for item in info.get("thumbnails") or [] if isinstance(item, dict)]
        if not thumbnails:
            warnings.append("No thumbnail metadata was provided by YouTube")
            return None

        def _thumb_rank(item: dict[str, Any]) -> tuple[int, int]:
            def _num(value: object) -> int:
                if isinstance(value, bool):
                    return 0
                if isinstance(value, (int, float)):
                    return int(value)
                if isinstance(value, str):
                    try:
                        return int(float(value))
                    except ValueError:
                        return 0
                return 0

            return (
                _num(item.get("width")) * _num(item.get("height")),
                _num(item.get("preference")),
            )

        thumbnails.sort(key=_thumb_rank, reverse=True)
        selected = thumbnails[0]
        url = selected.get("url")
        if not isinstance(url, str) or not url.startswith("https://"):
            warnings.append("Thumbnail URL was invalid")
            return None
        raw_path = destination / "thumbnail.jpg"
        if raw_path.exists() and raw_path.stat().st_size > 0:
            return raw_path  # cached from a previous attempt
        try:
            content = self._http_get(url, max_bytes=30 * 1024 * 1024)
            if content[:3] == b"\xff\xd8\xff":
                atomic_write_bytes(raw_path, content)
                return raw_path
            temp_path = destination / "thumbnail.original"
            atomic_write_bytes(temp_path, content)
            converted = self._convert_thumbnail(temp_path, raw_path)
            temp_path.unlink(missing_ok=True)
            if converted is not None:
                return converted
            warnings.append("Thumbnail could not be converted to JPEG")
            return None
        except Exception as exc:
            warnings.append(f"Thumbnail download failed: {_sanitize_warning(exc)}")
            return None

    def _convert_thumbnail(self, source: Path, target: Path) -> Path | None:
        ffmpeg = shutil.which("ffmpeg")
        if not ffmpeg:
            return None
        temp_target = target.with_name(target.name + ".tmp.jpg")
        try:
            result = subprocess.run(
                [
                    ffmpeg,
                    "-nostdin",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-y",
                    "-i",
                    str(source),
                    "-frames:v",
                    "1",
                    "-q:v",
                    "2",
                    str(temp_target),
                ],
                capture_output=True,
                text=True,
                check=False,
                creationflags=NO_WINDOW,
                timeout=120,
            )
        except (subprocess.TimeoutExpired, OSError):
            temp_target.unlink(missing_ok=True)
            return None
        if result.returncode != 0 or not temp_target.exists() or temp_target.stat().st_size == 0:
            temp_target.unlink(missing_ok=True)
            return None
        temp_target.replace(target)
        return target

    def _download_subtitles(
        self,
        info: dict[str, Any],
        destination: Path,
        warnings: list[str],
    ) -> list[Path]:
        patterns = [
            pattern.strip()
            for pattern in self.config.subtitle_languages.split(",")
            if pattern.strip()
        ]
        outputs: list[Path] = []
        for kind, collection in (
            ("manual", info.get("subtitles") or {}),
            ("auto", info.get("automatic_captions") or {}),
        ):
            if not isinstance(collection, dict):
                continue
            for language, tracks in sorted(collection.items()):
                if not isinstance(language, str) or not _language_matches(language, patterns):
                    continue
                if not isinstance(tracks, list):
                    continue
                track = _select_subtitle_track(tracks)
                if track is None:
                    continue
                url = track.get("url")
                if not isinstance(url, str) or not url.startswith("https://"):
                    continue
                extension = str(track.get("ext") or "vtt")
                if not re.fullmatch(r"[a-z0-9]{1,8}", extension):
                    extension = "vtt"
                safe_language = re.sub(r"[^A-Za-z0-9._-]+", "_", language)
                output = destination / f"captions-{kind}.{safe_language}.{extension}"
                if output.exists() and output.stat().st_size > 0:
                    outputs.append(output)  # cached from a previous attempt
                    continue
                try:
                    content = self._http_get(url, max_bytes=50 * 1024 * 1024)
                    atomic_write_bytes(output, content)
                    outputs.append(output)
                except Exception as exc:
                    warnings.append(
                        f"{kind} captions for {language} failed: {_sanitize_warning(exc)}"
                    )
        if not outputs:
            warnings.append("No matching English captions were available")
        return outputs

    def _http_get(self, url: str, *, max_bytes: int) -> bytes:
        with self._http_lock:
            return self._http_get_inner(url, max_bytes=max_bytes)

    def _http_get_inner(self, url: str, *, max_bytes: int) -> bytes:
        last_error: Exception | None = None
        for attempt in range(1, 4):
            try:
                with self.http.get(url, stream=True, timeout=(30, 120)) as response:
                    response.raise_for_status()
                    declared = response.headers.get("Content-Length")
                    try:
                        declared_size = int(declared) if declared else 0
                    except ValueError:
                        declared_size = 0
                    if declared_size > max_bytes:
                        raise DownloadError(
                            f"Remote file is larger than the {max_bytes} byte limit"
                        )
                    chunks: list[bytes] = []
                    total = 0
                    for chunk in response.iter_content(1024 * 256):
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > max_bytes:
                            raise DownloadError(f"Remote file exceeded the {max_bytes} byte limit")
                        chunks.append(chunk)
                    return b"".join(chunks)
            except DownloadError:
                raise  # size-limit failures are deterministic; do not retry
            except Exception as exc:
                last_error = exc
                if attempt < 3:
                    self.logger.debug(
                        "HTTP retry %d for %s: %s", attempt, _sanitize_warning(url), exc
                    )
                    time.sleep(2**attempt)
        raise DownloadError(f"HTTP download failed: {_sanitize_warning(last_error)}")

    def _extract_json(self, extra_args: list[str]) -> dict[str, Any]:
        result = self._run([*self.base_args(), *extra_args])
        if (
            result.returncode != 0
            and is_youtube_auth_blocked(result.stderr + result.stdout)
            and self._can_escalate()
        ):
            self._escalate_to_auth("metadata request blocked")
            result = self._run([*self.base_args(), *extra_args])
        if result.returncode != 0:
            message = _tail(result.stderr) or result.stdout[-1000:]
            detail = redact(message.strip(), self._secrets())
            if is_youtube_auth_blocked(result.stderr + result.stdout):
                raise YouTubeBlockedError(f"{BLOCKED_HELP} yt-dlp: {_sanitize_warning(detail)}")
            raise EnumerationError(detail)
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as exc:
            raise EnumerationError(
                f"yt-dlp returned invalid JSON: {exc}; output starts with {result.stdout[:300]!r}"
            ) from exc

    def _run(
        self, args: list[str], timeout: float | None = 900
    ) -> subprocess.CompletedProcess[str]:
        self.logger.debug("Running yt-dlp: %s", _redacted_command(args))
        try:
            process = subprocess.Popen(
                args,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                creationflags=NO_WINDOW,
            )
        except OSError as exc:
            raise EnumerationError(f"Could not start yt-dlp: {exc}") from exc
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise EnumerationError(f"yt-dlp timed out after {timeout} seconds") from None
        except KeyboardInterrupt:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            raise
        if stderr:
            for line in stderr.splitlines()[-8:]:
                self.logger.debug("yt-dlp: %s", redact(line, self._secrets()))
        return subprocess.CompletedProcess(args, process.returncode, stdout, stderr)

    # No yt-dlp output for this long = stalled connection; kill and let the
    # caller's retry resume from the .part file instead of hanging forever.
    DOWNLOAD_STALL_SECONDS = 600
    # Absolute cap even if progress lines keep trickling (KB/s for days).
    DOWNLOAD_MAX_SECONDS = 6 * 3600

    def _run_with_progress(self, args: list[str], label: str) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryFile("w+", encoding="utf-8", errors="replace") as errors:
            process = subprocess.Popen(
                args,
                stdout=subprocess.PIPE,
                stderr=errors,
                text=True,
                encoding="utf-8",
                errors="replace",
                creationflags=NO_WINDOW,
            )
            lines: Queue[str | None] = Queue()

            def _reader() -> None:
                try:
                    if process.stdout is not None:
                        for line in process.stdout:
                            lines.put(line)
                except (OSError, ValueError):
                    pass
                finally:
                    lines.put(None)

            reader = threading.Thread(target=_reader, daemon=True)
            reader.start()
            stalled = False
            try:
                started_at = time.monotonic()
                last_output = started_at
                while True:
                    try:
                        line = lines.get(timeout=30)
                    except Empty:
                        if process.poll() is not None:
                            break
                        if time.monotonic() - started_at > self.DOWNLOAD_MAX_SECONDS:
                            self.logger.warning(
                                "yt-dlp download of %s exceeded %ds total; killing it (resumable)",
                                label,
                                self.DOWNLOAD_MAX_SECONDS,
                            )
                            process.kill()
                            stalled = True
                            break
                        if time.monotonic() - last_output > self.DOWNLOAD_STALL_SECONDS:
                            self.logger.warning(
                                "yt-dlp stalled for %ds on %s; killing it (resumable)",
                                self.DOWNLOAD_STALL_SECONDS,
                                label,
                            )
                            process.kill()
                            stalled = True
                            break
                        continue
                    if line is None:
                        break
                    last_output = time.monotonic()
                    if last_output - started_at > self.DOWNLOAD_MAX_SECONDS:
                        self.logger.warning(
                            "yt-dlp download of %s exceeded %ds total; killing it (resumable)",
                            label,
                            self.DOWNLOAD_MAX_SECONDS,
                        )
                        process.kill()
                        stalled = True
                        break
                    match = re.match(r"PB\s+([\d.]+)%", line)
                    if match:
                        pct = float(match.group(1))
                        progress(label, pct, 100, self.logger)
                        context = getattr(self._dl_local, "context", None)
                        if self.download_progress_hook is not None and context is not None:
                            with contextlib.suppress(Exception):
                                self.download_progress_hook(context[0], context[1], pct)
                try:
                    process.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            except BaseException:
                process.kill()
                with contextlib.suppress(Exception):
                    process.wait(timeout=60)
                raise
            errors.seek(0)
            stderr_text = errors.read()
            if stalled:
                stderr_text += "\nyt-dlp stalled (no output); killed for resume-retry"
                return subprocess.CompletedProcess(args, -1, "", stderr_text)
            return subprocess.CompletedProcess(args, process.returncode, "", stderr_text)

    def _secrets(self) -> list[str]:
        return [os.environ.get(name, "") for name in ("IA_ACCESS_KEY", "IA_SECRET_KEY")]


def _select_subtitle_track(tracks: list[Any]) -> dict[str, Any] | None:
    valid = [track for track in tracks if isinstance(track, dict) and track.get("url")]
    if not valid:
        return None
    preference = {"vtt": 0, "srt": 1, "json3": 2}
    valid.sort(key=lambda track: preference.get(str(track.get("ext") or ""), 9))
    return valid[0]


def _is_corrupt_part_error(text: str) -> bool:
    lowered = text.lower()
    return ".part" in lowered and "no such file or directory" in lowered


def _cleanup_part_sidecars(output_path: Path) -> None:
    for sidecar in output_path.parent.glob(f"{output_path.name}.part*"):
        sidecar.unlink(missing_ok=True)
    output_path.with_name(f"{output_path.name}.ytdl").unlink(missing_ok=True)


def _language_matches(language: str, patterns: list[str]) -> bool:
    for pattern in patterns:
        try:
            if re.fullmatch(pattern, language):
                return True
        except re.error:
            if language == pattern:
                return True
    return False


def _tail(value: str, limit: int = 2000) -> str:
    return value.strip()[-limit:]


def validate_youtube_url(url: str) -> bool:
    parsed = urlparse(url)
    hostname = parsed.hostname or ""
    return parsed.scheme in {"http", "https"} and (
        hostname == "youtube.com" or hostname.endswith(".youtube.com")
    )


def _sanitize_warning(value: object) -> str:
    """Strip URLs (signed googlevideo URLs carry expiring tokens) from text
    that may end up in published manifests/logs."""
    text = str(value)
    return re.sub(r"https?://\S+", "<url>", text)


def _redacted_command(args: list[str]) -> str:
    """Join argv for debug logs without cookie paths or token-like values."""
    safe: list[str] = []
    skip_label: str | None = None
    for arg in args:
        if skip_label is not None:
            safe.append(skip_label)
            skip_label = None
            continue
        if arg == "--cookies":
            safe.append(arg)
            skip_label = "<cookies-file>"
            continue
        if arg == "--cookies-from-browser":
            safe.append(arg)
            skip_label = "<browser>"
            continue
        if arg.startswith("--cookies-from-browser="):
            safe.append("--cookies-from-browser=<browser>")
            continue
        if arg.startswith("--cookies="):
            safe.append("--cookies=<cookies-file>")
            continue
        safe.append(re.sub(r"(token=)[^,}\s]+", r"\1<redacted>", arg))
    return " ".join(safe)
