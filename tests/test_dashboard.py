# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import logging

from bagelvault.dashboard import (
    UploadProgress,
    _Renderer,
    format_dashboard,
    upload_dashboard,
)


def test_tracker_events_and_idempotent_done() -> None:
    tracker = UploadProgress()
    tracker.register("AbC_-123xyZ")
    tracker.register_totals("AbC_-123xyZ", 2, 300)
    tracker.on_event("file_start", "AbC_-123xyZ", "a.mp4", 100)
    tracker.on_event("file_sent", "AbC_-123xyZ", "a.mp4", 100)
    tracker.on_event("file_done", "AbC_-123xyZ", "a.mp4", 100)
    tracker.on_event("file_done", "AbC_-123xyZ", "a.mp4", 100)  # duplicate: ignored
    tracker.on_event("verifying", "AbC_-123xyZ", "", 0)
    (item,) = tracker.snapshot()
    assert item.phase == "verifying"
    assert item.done_count == 1
    assert item.done_bytes == 100
    assert tracker.sent_bytes() == 100  # only file_sent counts toward rate


def test_file_progress_counts_bytes_once() -> None:
    tracker = UploadProgress()
    tracker.register_files("AbC_-123xyZ", {"a.mp4": 100})
    tracker.on_event("file_start", "AbC_-123xyZ", "a.mp4", 100)
    tracker.on_event("file_progress", "AbC_-123xyZ", "a.mp4", 40)
    tracker.on_event("file_progress", "AbC_-123xyZ", "a.mp4", 80)
    tracker.on_event("file_sent", "AbC_-123xyZ", "a.mp4", 100)
    tracker.on_event("file_done", "AbC_-123xyZ", "a.mp4", 100)
    assert tracker.sent_bytes() == 100  # progress deltas + remainder, no double count


def test_done_phase_credits_registered_files() -> None:
    tracker = UploadProgress()
    tracker.register_files("AbC_-123xyZ", {"a.mp4": 100, "b.mp4": 300})
    tracker.set_phase("AbC_-123xyZ", "done")  # already-complete remotely: no file events
    (item,) = tracker.snapshot()
    assert item.done_count == 2
    assert item.done_bytes == 400


def test_landed_file_counts_toward_throughput_once() -> None:
    tracker = UploadProgress()
    tracker.register_files("AbC_-123xyZ", {"a.mp4": 100, "b.mp4": 50})
    tracker.on_event("file_done", "AbC_-123xyZ", "a.mp4", 100)  # landed, never sent
    tracker.on_event("file_sent", "AbC_-123xyZ", "b.mp4", 50)
    tracker.on_event("file_done", "AbC_-123xyZ", "b.mp4", 50)  # sent then done: no double
    assert tracker.sent_bytes() == 150


def test_download_progress_in_dashboard() -> None:
    tracker = UploadProgress()
    tracker.register("AbC_-123xyZ")
    tracker.download_progress("AbC_-123xyZ", "video-720p.mp4", 62.0)
    (item,) = tracker.snapshot()
    assert item.phase == "downloading"
    lines = format_dashboard(tracker.snapshot(), rate_mib_s=0.0, concurrency=1, width=200)
    assert any("downloading video-720p.mp4" in line and "62%" in line for line in lines)


def test_renderer_skips_unchanged_frames(monkeypatch) -> None:
    class FakeTty:
        def __init__(self):
            self.text = ""

        def isatty(self):
            return True

        def write(self, data):
            self.text += data

        def flush(self):
            pass

    tty = FakeTty()
    monkeypatch.setattr("bagelvault.dashboard.sys.stderr", tty)
    tracker = UploadProgress()
    tracker.register("AbC_-123xyZ")
    renderer = _Renderer(tracker, logging.getLogger("t"), lambda: 1, True)
    renderer._render_once()
    after_first = tty.text
    assert "\033[10A" in after_first  # reserved space then moved to block top
    renderer._render_once()
    assert tty.text == after_first  # unchanged state: no redraw spam
    tracker.set_phase("AbC_-123xyZ", "uploading")
    renderer._render_once()
    assert tty.text.count("\033[10A") == 2  # changed state redraws from block top


def test_current_file_elapsed_shown(monkeypatch) -> None:
    now = [1000.0]
    monkeypatch.setattr("bagelvault.dashboard.time.monotonic", lambda: now[0])
    tracker = UploadProgress()
    tracker.register_files("AbC_-123xyZ", {"master.mp4": 100})
    tracker.on_event("file_start", "AbC_-123xyZ", "master.mp4", 100)
    now[0] += 754  # 12m34s later, still in flight
    (item,) = tracker.snapshot()
    assert item.current == ("master.mp4 · 12m in flight",)


def test_format_includes_eta_when_rate_known() -> None:
    from bagelvault.dashboard import ItemSnapshot

    snap = ItemSnapshot(
        video_id="AbC_-123xyZ",
        phase="done",
        total_files=2,
        total_bytes=200 * 1024 * 1024,
        done_count=1,
        done_bytes=100 * 1024 * 1024,
        current=(),
    )
    lines = format_dashboard([snap], rate_mib_s=10.0, concurrency=4, width=200)
    assert "ETA 10s" in lines[0]  # 100 MiB remaining at 10 MiB/s


def test_format_dashboard_lines() -> None:
    tracker = UploadProgress()
    tracker.register("AbC_-123xyZ")
    tracker.register_totals("AbC_-123xyZ", 4, 400)
    tracker.on_event("file_start", "AbC_-123xyZ", "a.mp4", 100)
    tracker.on_event("file_done", "AbC_-123xyZ", "a.mp4", 100)
    tracker.register("XyZ_-123AbC")
    tracker.set_phase("XyZ_-123AbC", "done")
    lines = format_dashboard(tracker.snapshot(), rate_mib_s=2.5, concurrency=5, width=200)
    assert "1/2" in lines[0]  # one item done
    assert "AbC_-123xyZ" in lines[1]
    assert "25%" in lines[1]
    assert "concurrency 5" in lines[0]
    assert all(len(line) <= 200 for line in lines)
    assert len(lines) == 10  # fixed height for stable cursor math


def test_dashboard_context_logs_final_summary(caplog) -> None:
    tracker = UploadProgress()
    tracker.register("AbC_-123xyZ")
    tracker.register_totals("AbC_-123xyZ", 1, 100)
    logger = logging.getLogger("bagelvault.tests.dashboard")
    with (
        caplog.at_level(logging.INFO, logger="bagelvault.tests.dashboard"),
        upload_dashboard(tracker, logger, lambda: 3),
    ):
        tracker.on_event("file_sent", "AbC_-123xyZ", "a.mp4", 100)
        tracker.on_event("file_done", "AbC_-123xyZ", "a.mp4", 100)
        tracker.set_phase("AbC_-123xyZ", "done")
    assert "Finished:" in caplog.text
    assert "1/1" in caplog.text
