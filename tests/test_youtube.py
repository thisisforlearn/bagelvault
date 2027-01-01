# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
from test_config import ROOT

from bagelvault.config import load_config
from bagelvault.errors import ConfigError, DownloadError, YouTubeBlockedError
from bagelvault.youtube import (
    YtDlpClient,
    _redacted_command,
    is_media_forbidden,
    is_youtube_auth_blocked,
)


def test_base_args_include_extractor_args(tmp_path, logger) -> None:
    config = load_config(ROOT / "config.toml")
    config = replace(
        config,
        ytdlp_extractor_args="youtube:player_client=default",
        work_dir=(tmp_path / "work").resolve(),
    )
    client = YtDlpClient(config, logger)
    assert "--extractor-args" in " ".join(client.base_args())


def test_base_args_omits_extractor_flags_when_unset(tmp_path, logger) -> None:
    config = load_config(ROOT / "config.toml")
    config = replace(config, ytdlp_extractor_args="", work_dir=(tmp_path / "work").resolve())
    client = YtDlpClient(config, logger)
    assert "--extractor-args" not in " ".join(client.base_args())


def test_base_args_passes_cookies_file(tmp_path, logger) -> None:
    config = load_config(ROOT / "config.toml")
    cookies = tmp_path / "cookies.txt"
    cookies.write_text("", encoding="utf-8")
    config = replace(
        config,
        ytdlp_extractor_args="",
        cookies_file=cookies,
        anonymous_first=False,
        work_dir=(tmp_path / "work").resolve(),
    )
    client = YtDlpClient(config, logger)
    args = client.base_args()
    assert args[args.index("--cookies") + 1] == str(cookies)


def test_base_args_passes_cookies_from_browser(tmp_path, logger) -> None:
    config = load_config(ROOT / "config.toml")
    config = replace(
        config,
        ytdlp_extractor_args="",
        cookies_from_browser="firefox",
        anonymous_first=False,
        work_dir=(tmp_path / "work").resolve(),
    )
    client = YtDlpClient(config, logger)
    args = client.base_args()
    assert args[args.index("--cookies-from-browser") + 1] == "firefox"
    assert "--cookies" not in args


def test_anonymous_first_omits_cookies_until_escalation(tmp_path, logger) -> None:
    config = load_config(ROOT / "config.toml")
    cookies = tmp_path / "cookies.txt"
    cookies.write_text("", encoding="utf-8")
    config = replace(
        config,
        ytdlp_extractor_args="",
        cookies_file=cookies,
        anonymous_first=True,
        work_dir=(tmp_path / "work").resolve(),
    )
    client = YtDlpClient(config, logger)
    assert "--cookies" not in client.base_args()
    assert client._can_escalate()
    client._escalate_to_auth("test")
    assert "--cookies" in client.base_args()
    assert not client._can_escalate()


@pytest.mark.parametrize(
    "text",
    [
        "ERROR: [youtube] x: Sign in to confirm you're not a bot. "
        "Use --cookies-from-browser or --cookies for the authentication.",
        "ERROR: Failed to decrypt with DPAPI. See https://github.com/yt-dlp/yt-dlp/issues/10927",
        "ERROR: HTTP Error 429: Too Many Requests",
        "Please complete the captcha to continue",
    ],
)
def test_auth_blocked_detection(text) -> None:
    assert is_youtube_auth_blocked(text)


@pytest.mark.parametrize(
    "text",
    [
        "This video is private",
        "Video unavailable",
        "HTTP Error 404: Not Found",
        # Age gates share the "Sign in to confirm" phrasing; not a bot block.
        "Sign in to confirm your age",
        # The --cookies-from-browser hint alone does not prove a session block.
        "Use --cookies-from-browser or --cookies for the authentication",
        # A single 403 is not by itself a session block.
        "yt-dlp failed: HTTP Error 403: Forbidden",
    ],
)
def test_auth_blocked_detection_negatives(text) -> None:
    assert not is_youtube_auth_blocked(text)


def test_media_forbidden_detection() -> None:
    assert is_media_forbidden("unable to download video data: HTTP Error 403: Forbidden")
    assert is_media_forbidden("HTTP 403 Forbidden")
    assert not is_media_forbidden("HTTP Error 404: Not Found")


def test_base_args_rejects_injected_browser_value(tmp_path, logger) -> None:
    config = load_config(ROOT / "config.toml")
    config = replace(
        config, cookies_from_browser="--exec=evil", work_dir=(tmp_path / "work").resolve()
    )
    client = YtDlpClient(config, logger)
    with pytest.raises(ConfigError):
        client.base_args()


def test_redacted_command_covers_equals_form() -> None:
    rendered = _redacted_command(
        ["yt-dlp", "--cookies-from-browser=chrome", "--cookies=/tmp/c.txt"]
    )
    assert "chrome" not in rendered
    assert "/tmp/c.txt" not in rendered


def test_download_format_bot_block_raises_blocked(tmp_path, logger, monkeypatch) -> None:
    import subprocess

    config = load_config(ROOT / "config.toml")
    config = replace(config, work_dir=(tmp_path / "work").resolve())
    client = YtDlpClient(config, logger)
    stderr = (
        "ERROR: [youtube] abc: Sign in to confirm you're not a bot. "
        "Use --cookies-from-browser or --cookies"
    )
    monkeypatch.setattr(
        client,
        "_run_with_progress",
        lambda args, label: subprocess.CompletedProcess(args, 1, "", stderr),
    )
    with pytest.raises(YouTubeBlockedError, match="cookies"):
        client.download_format("AbC_-123xyZ", "140", tmp_path / "audio-140.m4a")


def test_download_format_403_needs_second_distinct_video(tmp_path, logger, monkeypatch) -> None:
    import subprocess

    config = load_config(ROOT / "config.toml")
    config = replace(config, work_dir=(tmp_path / "work").resolve())
    client = YtDlpClient(config, logger)
    stderr = "ERROR: unable to download video data: HTTP Error 403: Forbidden"
    monkeypatch.setattr(
        client,
        "_run_with_progress",
        lambda args, label: subprocess.CompletedProcess(args, 1, "", stderr),
    )
    # First video (twice): an ordinary per-video failure, attempt counted.
    for _ in range(2):
        with pytest.raises(DownloadError):
            client.download_format("AbC_-123xyZ", "140", tmp_path / "a.m4a")
    # A second distinct video corroborates a session-wide block.
    with pytest.raises(YouTubeBlockedError):
        client.download_format("XyZ_-123AbC", "140", tmp_path / "b.m4a")


def test_fetch_video_info_bot_block_classified(tmp_path, logger, monkeypatch) -> None:
    import subprocess

    config = load_config(ROOT / "config.toml")
    config = replace(config, work_dir=(tmp_path / "work").resolve())
    client = YtDlpClient(config, logger)
    stderr = "ERROR: [youtube] AbC_-123xyZ: Sign in to confirm you're not a bot."
    monkeypatch.setattr(
        client,
        "_run",
        lambda args, timeout=None: subprocess.CompletedProcess(args, 1, "", stderr),
    )
    with pytest.raises(YouTubeBlockedError):
        client.fetch_video_info("AbC_-123xyZ")


def test_download_format_cleans_corrupt_part_and_retries(tmp_path, logger, monkeypatch) -> None:
    import subprocess

    config = load_config(ROOT / "config.toml")
    config = replace(config, work_dir=(tmp_path / "work").resolve())
    client = YtDlpClient(config, logger)
    output = tmp_path / "video-230.mp4"
    stray = tmp_path / "video-230.mp4.part-Frag62"
    stray.write_bytes(b"frag")
    calls: list[list[str]] = []

    def _fake_run(args, label):
        calls.append(list(args))
        if len(calls) == 1:
            return subprocess.CompletedProcess(
                args,
                1,
                "",
                f"ERROR: Unable to download video: [Errno 2] No such file or directory: '{stray}'",
            )
        output.write_bytes(b"fake-media")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(client, "_run_with_progress", _fake_run)
    got = client.download_format("AbC_-123xyZ", "230", output)
    assert got == output
    assert len(calls) == 2
    assert not stray.exists()  # corrupt sidecar removed before the retry


def test_download_format_403_retried_with_fresh_url(tmp_path, logger, monkeypatch) -> None:
    import subprocess

    config = load_config(ROOT / "config.toml")
    config = replace(config, work_dir=(tmp_path / "work").resolve())
    client = YtDlpClient(config, logger)
    client._forbidden_videos.add("OtherVideo1")  # would corroborate on next 403
    calls: list[list[str]] = []

    def _fake_run(args, label):
        calls.append(list(args))
        if len(calls) == 1:
            return subprocess.CompletedProcess(
                args, 1, "", "ERROR: unable to download video data: HTTP Error 403: Forbidden"
            )
        output = Path(args[args.index("-o") + 1])
        output.write_bytes(b"fake-media")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(client, "_run_with_progress", _fake_run)
    got = client.download_format("AbC_-123xyZ", "243", tmp_path / "video-243.webm")
    assert got.exists()
    assert len(calls) == 2
    assert client._forbidden_videos == {"OtherVideo1"}  # only this video's entry cleared


def test_fetch_escalates_to_cookies_and_retries(tmp_path, logger, monkeypatch) -> None:
    import json
    import subprocess

    cookies = tmp_path / "cookies.txt"
    cookies.write_text("", encoding="utf-8")
    config = load_config(ROOT / "config.toml")
    config = replace(config, cookies_file=cookies, work_dir=(tmp_path / "work").resolve())
    client = YtDlpClient(config, logger)
    bot = "ERROR: [youtube] AbC_-123xyZ: Sign in to confirm you're not a bot."
    payload = json.dumps(
        {
            "id": "AbC_-123xyZ",
            "channel_id": config.channel_id,
            "title": "t",
            "duration": 10,
            "description": "d",
        }
    )
    calls: list[list[str]] = []

    def _fake_run(args, timeout=None):
        calls.append(list(args))
        if len(calls) == 1:
            return subprocess.CompletedProcess(args, 1, "", bot)
        return subprocess.CompletedProcess(args, 0, payload, "")

    monkeypatch.setattr(client, "_run", _fake_run)
    info = client.fetch_video_info("AbC_-123xyZ")
    assert info["id"] == "AbC_-123xyZ"
    assert "--cookies" not in calls[0]  # anonymous first
    assert calls[1][calls[1].index("--cookies") + 1] == str(cookies)  # then cookies


def test_download_format_escalates_on_403_and_retries(tmp_path, logger, monkeypatch) -> None:
    import subprocess

    cookies = tmp_path / "cookies.txt"
    cookies.write_text("", encoding="utf-8")
    config = load_config(ROOT / "config.toml")
    config = replace(config, cookies_file=cookies, work_dir=(tmp_path / "work").resolve())
    client = YtDlpClient(config, logger)
    calls: list[list[str]] = []
    forbidden = "ERROR: unable to download video data: HTTP Error 403: Forbidden"

    def _fake_run(args, label):
        calls.append(list(args))
        if len(calls) == 1:
            return subprocess.CompletedProcess(args, 1, "", forbidden)
        output = Path(args[args.index("-o") + 1])
        output.write_bytes(b"fake-media")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(client, "_run_with_progress", _fake_run)
    got = client.download_format("AbC_-123xyZ", "140", tmp_path / "audio-140.m4a")
    assert got.exists()
    assert "--cookies" not in calls[0]
    assert "--cookies" in calls[1]
