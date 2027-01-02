# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal
"""Live upload progress tracking + rendering.

The tracker is fed by runner phase changes and by archive_org file
events (start/sent/done). Rendering is ANSI redraw on a TTY and a
throttled one-line summary in log files, so parallel workers never
garble each other's output.
"""

from __future__ import annotations

import logging
import os
import shutil
import sys
import threading
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, field

from .utils import human_bytes


@dataclass
class _ItemProgress:
    video_id: str
    phase: str = "queued"
    total_files: int = 0
    total_bytes: int = 0
    done_files: set[str] = field(default_factory=set)
    current_files: set[str] = field(default_factory=set)
    sent_files: set[str] = field(default_factory=set)
    download_pct: float = 0.0
    download_file: str = ""
    current_since: dict[str, float] = field(default_factory=dict)
    current_bytes: dict[str, int] = field(default_factory=dict)

    @property
    def done_bytes(self) -> int:
        return sum(self._sizes.get(name, 0) for name in self.done_files)

    _sizes: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class ItemSnapshot:
    video_id: str
    phase: str
    total_files: int
    total_bytes: int
    done_count: int
    done_bytes: int
    current: tuple[str, ...]
    download_pct: float = 0.0
    download_file: str = ""


class UploadProgress:
    """Thread-safe progress state for one upload/run session."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._items: dict[str, _ItemProgress] = {}
        self._sent_bytes = 0

    def _item(self, video_id: str) -> _ItemProgress:
        item = self._items.get(video_id)
        if item is None:
            item = _ItemProgress(video_id=video_id)
            self._items[video_id] = item
        return item

    def register(self, video_id: str) -> None:
        with self._lock:
            self._item(video_id)

    def register_totals(self, video_id: str, total_files: int, total_bytes: int) -> None:
        with self._lock:
            item = self._item(video_id)
            if total_files:
                item.total_files = total_files
            if total_bytes:
                item.total_bytes = total_bytes

    def register_files(self, video_id: str, sizes: dict[str, int]) -> None:
        with self._lock:
            item = self._item(video_id)
            item._sizes.update(sizes)
            if sizes:
                item.total_files = len(sizes)
                item.total_bytes = sum(sizes.values())

    def set_phase(self, video_id: str, phase: str) -> None:
        with self._lock:
            item = self._item(video_id)
            item.phase = phase
            if phase == "done":
                # Items that were already complete remotely fire no file
                # events; credit every registered file so bars/percent
                # reflect reality instead of showing 0%.
                item.done_files.update(item._sizes)
                item.current_files.clear()

    def on_event(self, event: str, video_id: str, filename: str, size: int) -> None:
        with self._lock:
            item = self._item(video_id)
            if filename and size:
                item._sizes[filename] = size
            if event == "file_start" and filename:
                item.current_files.add(filename)
                item.current_since[filename] = time.monotonic()
                if item.phase in ("queued", "building"):
                    item.phase = "uploading"
            elif event == "file_progress" and filename:
                item.current_files.add(filename)
                item.current_since.setdefault(filename, time.monotonic())
                previous = item.current_bytes.get(filename, 0)
                if size > previous:
                    self._sent_bytes += size - previous
                    item.current_bytes[filename] = size
            elif event == "file_sent":
                if filename not in item.sent_files:
                    item.sent_files.add(filename)
                    already = item.current_bytes.get(filename, 0)
                    if size > already:
                        self._sent_bytes += size - already
            elif event == "file_done" and filename:
                item.current_files.discard(filename)
                item.current_since.pop(filename, None)
                if filename not in item.sent_files and filename not in item.done_files:
                    self._sent_bytes += size  # landed/previous-pass files: completed work
                item.done_files.add(filename)
            elif event == "verifying":
                item.phase = "verifying"
                item.current_files.clear()

    def download_progress(self, video_id: str, filename: str, pct: float) -> None:
        with self._lock:
            item = self._item(video_id)
            item.download_file = filename
            item.download_pct = max(0.0, min(100.0, pct))
            if item.phase in ("queued", "building"):
                item.phase = "downloading"

    def sent_bytes(self) -> int:
        with self._lock:
            return self._sent_bytes

    def snapshot(self) -> list[ItemSnapshot]:
        with self._lock:
            now = time.monotonic()
            result = []
            for item in self._items.values():
                current = []
                for name in sorted(item.current_files):
                    started = item.current_since.get(name)
                    sent = item.current_bytes.get(name, 0)
                    elapsed = int(now - started) if started is not None else 0
                    if sent:
                        current.append(f"{name} · {sent / 1048576:.0f}MiB sent · {elapsed // 60}m")
                    elif started is not None and elapsed >= 60:
                        current.append(f"{name} · {elapsed // 60}m in flight")
                    else:
                        current.append(name)
                result.append(
                    ItemSnapshot(
                        video_id=item.video_id,
                        phase=item.phase,
                        total_files=item.total_files,
                        total_bytes=item.total_bytes,
                        done_count=len(item.done_files),
                        done_bytes=item.done_bytes,
                        current=tuple(current),
                        download_pct=item.download_pct,
                        download_file=item.download_file,
                    )
                )
            return result


def _format_eta(seconds: float) -> str:
    if seconds < 60:
        return f"{int(seconds)}s"
    total_minutes = int(seconds // 60)
    if total_minutes < 60:
        return f"{total_minutes}m"
    return f"{total_minutes // 60}h {total_minutes % 60:02d}m"


def format_dashboard(
    items: list[ItemSnapshot],
    *,
    rate_mib_s: float,
    concurrency: int,
    width: int = 100,
) -> list[str]:
    total_items = len(items)
    done_items = sum(1 for i in items if i.phase == "done")
    total_files = sum(i.total_files for i in items)
    done_files = sum(i.done_count for i in items)
    total_bytes = sum(i.total_bytes for i in items)
    done_bytes = sum(i.done_bytes for i in items)
    pct = (done_bytes / total_bytes * 100) if total_bytes else 0.0
    eta_text = ""
    if rate_mib_s > 0.05 and total_bytes > done_bytes:
        eta_seconds = (total_bytes - done_bytes) / (1024 * 1024) / rate_mib_s
        eta_text = f"  ETA {_format_eta(eta_seconds)}"
    rate_text = f"{rate_mib_s:.2f}" if rate_mib_s < 1 else f"{rate_mib_s:.1f}"
    header = (
        f"bagelvault upload  items {done_items}/{total_items} done ({pct:.0f}%)  "
        f"files {done_files}/{total_files}  {human_bytes(done_bytes)}/{human_bytes(total_bytes)}  "
        f"~{rate_text} MiB/s avg  concurrency {concurrency}{eta_text}"
    )
    lines = [header[:width]]
    active = [
        i
        for i in items
        if i.phase in ("uploading", "verifying", "building", "downloading", "backoff")
    ]
    active.sort(key=lambda i: i.done_bytes / i.total_bytes if i.total_bytes else 0)
    for item in active[:8]:
        if item.phase in ("building", "downloading") and item.download_file:
            frac = item.download_pct / 100
            filled = int(frac * 20)
            bar = "█" * filled + "░" * (20 - filled)
            line = f"  {item.video_id} [{bar}] {frac:5.0%} downloading {item.download_file[:28]}"
            lines.append(line[:width])
            continue
        frac = item.done_bytes / item.total_bytes if item.total_bytes else 0.0
        filled = int(frac * 20)
        bar = "█" * filled + "░" * (20 - filled)
        now = item.current[0] if item.current else item.phase
        extra = f" (+{len(item.current) - 1})" if len(item.current) > 1 else ""
        line = (
            f"  {item.video_id} [{bar}] {frac:5.0%} "
            f"{item.done_count}/{item.total_files} files "
            f"{human_bytes(item.done_bytes)}/{human_bytes(item.total_bytes)}  {now}{extra}"
        )
        lines.append(line[:width])
    queued = sum(1 for i in items if i.phase == "queued")
    parked = sum(1 for i in items if i.phase in ("parked", "prepared"))
    failed = sum(1 for i in items if i.phase in ("failed", "blocked"))
    lines.append(
        f"  queued {queued} · awaiting verify {parked} · failed/blocked {failed}".strip()[:width]
    )
    # Fixed height (header + 8 item slots + footer) keeps ANSI cursor
    # math stable as items start/finish.
    while len(lines) < 10:
        lines.append("")
    return lines[:10]


def _enable_windows_vt() -> bool:
    """Enable VIRTUAL_TERMINAL_PROCESSING on stderr (legacy conhost
    otherwise ignores ANSI escapes and the dashboard just appends)."""
    if os.name != "nt":
        return True
    try:
        import ctypes

        kernel32 = ctypes.windll.kernel32
        handle = kernel32.GetStdHandle(-12)  # STD_ERROR_HANDLE
        mode = ctypes.c_ulong()
        if not kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            return False
        return bool(kernel32.SetConsoleMode(handle, mode.value | 0x0004))
    except Exception:
        return False


class _Renderer(threading.Thread):
    def __init__(
        self,
        tracker: UploadProgress,
        logger: logging.Logger,
        concurrency_fn,
        tty: bool,
    ) -> None:
        super().__init__(daemon=True, name="bagelvault-dashboard")
        self._tracker = tracker
        self._logger = logger
        self._concurrency_fn = concurrency_fn
        self._tty = tty
        self._stop_event = threading.Event()
        self._started_at = time.monotonic()
        self._lines_drawn = 0
        self._last_signature: tuple[str, ...] | None = None

    def _rate(self) -> float:
        # Cumulative average since dashboard start: file completions are
        # bursty (a 200 MiB file lands all at once), so a short sliding
        # window reads 0.0 most of the time while big files transfer.
        elapsed = time.monotonic() - self._started_at
        if elapsed < 5:
            return 0.0
        return self._tracker.sent_bytes() / elapsed / (1024 * 1024)

    def _render_once(self) -> None:
        width = shutil.get_terminal_size((100, 20)).columns if self._tty else 100
        lines = format_dashboard(
            self._tracker.snapshot(),
            rate_mib_s=self._rate(),
            concurrency=self._concurrency_fn(),
            width=width,
        )
        signature = tuple(lines)
        if signature == self._last_signature:
            return  # unchanged: skip the redraw entirely (no flicker/spam)
        self._last_signature = signature
        if self._tty:
            out = sys.stderr
            if self._lines_drawn:
                # Cursor sits one line past the block (after final \n):
                # move up the full block height back to its first line.
                out.write(f"\033[{self._lines_drawn}A")
            else:
                # Reserve scroll space first so cursor-up never clamps.
                out.write("\n" * len(lines))
                out.write(f"\033[{len(lines)}A")
            for line in lines:
                out.write(f"\r\033[K{line}\n")
            self._lines_drawn = len(lines)
            out.flush()
        else:
            self._logger.info("%s", lines[0])

    def run(self) -> None:
        interval = 1.0 if self._tty else 30.0
        while not self._stop_event.wait(interval):
            self._render_once()

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=5)
        # Final summary always lands in the log file.
        width = shutil.get_terminal_size((100, 20)).columns if self._tty else 100
        lines = format_dashboard(
            self._tracker.snapshot(),
            rate_mib_s=self._rate(),
            concurrency=self._concurrency_fn(),
            width=width,
        )
        if self._tty and sys.stderr is not None and sys.stderr.isatty():
            self._logger.info("Finished: %s", lines[0])
        else:
            self._logger.info("Finished: %s", lines[0])


@contextmanager
def upload_dashboard(
    tracker: UploadProgress,
    logger: logging.Logger,
    concurrency_fn=lambda: 1,
) -> Generator[UploadProgress, None, None]:
    stream = sys.stderr
    tty = bool(stream is not None and stream.isatty()) and _enable_windows_vt()
    restored: list[tuple[logging.Handler, int]] = []
    if tty:
        # The dashboard owns the terminal: silence console log handlers
        # (file logging continues) and legacy progress writes, otherwise
        # interleaved lines desync the cursor-up redraw into garble.
        for handler in logging.getLogger("bagelvault").handlers:
            if isinstance(handler, logging.StreamHandler) and not isinstance(
                handler, logging.FileHandler
            ):
                restored.append((handler, handler.level))
                handler.setLevel(logging.CRITICAL)
        from . import net

        net.set_console_suppressed(True)
    renderer = _Renderer(tracker, logger, concurrency_fn, tty)
    renderer.start()
    try:
        yield tracker
    finally:
        renderer.stop()
        if tty:
            from . import net

            net.set_console_suppressed(False)
            for handler, level in restored:
                handler.setLevel(level)
