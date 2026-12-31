# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import logging

from bagelvault.dashboard import UploadProgress, format_dashboard, upload_dashboard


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
