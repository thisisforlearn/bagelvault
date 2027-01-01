# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

from pathlib import Path

import pytest

from bagelvault.config import load_config, load_credentials
from bagelvault.errors import ConfigError

ROOT = Path(__file__).resolve().parents[1]


def test_loads_project_config() -> None:
    config = load_config(ROOT / "config.toml")
    assert config.channel_id == "UCFCEuCsyWP0YkP3CZ3Mr01Q"
    assert config.channel_name == "The Plain Bagel"
    assert config.creator_email == "richard@theplainbagel.com"
    assert config.archiver_email == "nekomeowpurr@proton.me"
    assert config.archiver_name == "vaibhav"
    assert config.collection == "opensource_movies"
    assert config.tabs == ("videos", "shorts", "streams")
    assert config.work_dir.is_absolute()
    # Shipped config does not pre-acknowledge creator permission.
    assert config.permission_acknowledged is False
    # videos_dir omitted in shipped config: derived beside work_dir.
    assert config.downloads_dir == config.work_dir.parent / "videos"
    assert config.upload_timeout_seconds >= 1800


def test_unknown_key_is_rejected(tmp_path) -> None:
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    path = tmp_path / "config.toml"
    path.write_text(source + "\nunknown_key = true\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="Unknown config keys"):
        load_config(path)


def test_relative_work_dir_is_relative_to_config(tmp_path) -> None:
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace('work_dir = "./work"', 'work_dir = "./data/work"')
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    config = load_config(path)
    assert config.work_dir == (tmp_path / "data" / "work").resolve()


def test_invalid_override_collection() -> None:
    config = load_config(ROOT / "config.toml")
    with pytest.raises(ConfigError):
        config.with_overrides(collection="Not A Valid Collection")


def test_extractor_args_parsed_from_project_config() -> None:
    config = load_config(ROOT / "config.toml")
    # Shipped empty = yt-dlp default client (tv_simply/android_vr now 403).
    assert config.ytdlp_extractor_args == ""


def test_extractor_args_optional_and_normalised(tmp_path) -> None:
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace(
        'ytdlp_extractor_args = ""',
        "",
    )
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    config = load_config(path)
    assert config.ytdlp_extractor_args == ""


def test_extractor_args_must_contain_colon(tmp_path) -> None:
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace(
        'ytdlp_extractor_args = ""',
        'ytdlp_extractor_args = "not-a-valid-arg"',
    )
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigError, match="ytdlp_extractor_args"):
        load_config(path)


def test_extractor_args_rejects_non_string(tmp_path) -> None:
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace(
        'ytdlp_extractor_args = ""',
        "ytdlp_extractor_args = 5",
    )
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigError, match="must be a string"):
        load_config(path)


def test_cookies_from_browser_parsed(tmp_path) -> None:
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace('cookies_from_browser = ""', 'cookies_from_browser = "Firefox"')
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    config = load_config(path)
    assert config.cookies_from_browser == "firefox"


def test_cookies_from_browser_rejects_unknown(tmp_path) -> None:
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace('cookies_from_browser = ""', 'cookies_from_browser = "evil; rm -rf /"')
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigError, match="cookies_from_browser"):
        load_config(path)


def test_cookies_file_and_browser_conflict(tmp_path) -> None:
    cookies = tmp_path / "cookies.txt"
    cookies.write_text("", encoding="utf-8")
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace('cookies_file = ""', f'cookies_file = "{cookies.as_posix()}"')
    source = source.replace('cookies_from_browser = ""', 'cookies_from_browser = "firefox"')
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigError, match="cookies"):
        load_config(path)


def test_with_overrides_auth_conflict_and_clearing(tmp_path) -> None:
    config = load_config(ROOT / "config.toml")
    cookies = tmp_path / "cookies.txt"
    cookies.write_text("", encoding="utf-8")
    browser_config = config.with_overrides(cookies_from_browser="firefox")
    with pytest.raises(ConfigError, match="only one"):
        browser_config.with_overrides(cookies_file=cookies)
    # Clearing the browser first makes setting the file legal.
    cleared = browser_config.with_overrides(cookies_from_browser="")
    assert cleared.with_overrides(cookies_file=cookies).cookies_file == cookies.resolve()
    with pytest.raises(ConfigError):
        config.with_overrides(cookies_from_browser=123)  # type: ignore[arg-type]


def _write_config(tmp_path, cookies_file_line=None, browser_line=None):
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    if cookies_file_line is not None:
        source = source.replace('cookies_file = ""', cookies_file_line)
    if browser_line is not None:
        source = source.replace('cookies_from_browser = ""', browser_line)
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    return path


def test_env_cookies_file_overrides_toml_browser(tmp_path, monkeypatch) -> None:
    cookies = tmp_path / "cookies.txt"
    cookies.write_text("", encoding="utf-8")
    path = _write_config(tmp_path, browser_line='cookies_from_browser = "firefox"')
    monkeypatch.setenv("YT_COOKIES_FILE", str(cookies))
    monkeypatch.delenv("YT_COOKIES_FROM_BROWSER", raising=False)
    config = load_config(path)
    assert config.cookies_file == cookies.resolve()
    assert config.cookies_from_browser == ""


def test_env_browser_overrides_toml_file(tmp_path, monkeypatch) -> None:
    cookies = tmp_path / "cookies.txt"
    cookies.write_text("", encoding="utf-8")
    path = _write_config(tmp_path, cookies_file_line=f'cookies_file = "{cookies.as_posix()}"')
    monkeypatch.setenv("YT_COOKIES_FROM_BROWSER", "edge")
    monkeypatch.delenv("YT_COOKIES_FILE", raising=False)
    config = load_config(path)
    assert config.cookies_from_browser == "edge"
    assert config.cookies_file is None


def test_upload_item_parallelism_bounds(tmp_path) -> None:
    config = load_config(ROOT / "config.toml")
    assert config.upload_item_parallelism == 10  # shipped default
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace("upload_item_parallelism = 10", "upload_item_parallelism = 99")
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigError, match="upload_item_parallelism"):
        load_config(path)
    with pytest.raises(ConfigError, match="upload_item_parallelism"):
        config.with_overrides(upload_item_parallelism=0)


def test_run_download_lookahead_bounds(tmp_path) -> None:
    config = load_config(ROOT / "config.toml")
    assert config.run_download_lookahead == 2
    with pytest.raises(ConfigError, match="run_download_lookahead"):
        config.with_overrides(run_download_lookahead=5)
    source = (ROOT / "config.toml").read_text(encoding="utf-8")
    source = source.replace("run_download_lookahead = 2", "run_download_lookahead = 9")
    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigError, match="run_download_lookahead"):
        load_config(path)


def test_credentials_from_env(monkeypatch) -> None:
    monkeypatch.setenv("IA_ACCESS_KEY", "access123")
    monkeypatch.setenv("IA_SECRET_KEY", "secret123")
    credentials = load_credentials()
    assert credentials is not None
    assert credentials.access_key == "access123"
    assert credentials.secret_key == "secret123"


def test_missing_or_partial_credentials(monkeypatch) -> None:
    monkeypatch.delenv("IA_ACCESS_KEY", raising=False)
    monkeypatch.delenv("IA_SECRET_KEY", raising=False)
    assert load_credentials(required=False) is None
    with pytest.raises(ConfigError):
        load_credentials()
    monkeypatch.setenv("IA_ACCESS_KEY", "access123")
    with pytest.raises(ConfigError):
        load_credentials()
