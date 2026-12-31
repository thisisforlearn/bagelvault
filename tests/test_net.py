# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import logging

from bagelvault import net


def _fake_socket(reachable: set[str]):
    class FakeConnection:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def create_connection(address, timeout=None):
        host = address[0]
        if host in reachable:
            return FakeConnection()
        raise OSError("unreachable")

    return create_connection


def test_progress_tty_newline_only_on_completion_transition(monkeypatch) -> None:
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
    monkeypatch.setattr(net.sys, "stderr", tty)
    net.progress("unique-label-tty", 50, 100)
    net.progress("unique-label-tty", 100, 100)
    net.progress("unique-label-tty", 100, 100)
    net.progress("unique-label-tty", 100, 100)
    assert tty.text.count("\n") == 1  # yt-dlp repeats PB 100% per fragment
    assert tty.text.count("100.0%") == 3  # bar redraws, but only one newline


def test_is_online_needs_quorum(monkeypatch) -> None:
    monkeypatch.setattr(net.socket, "create_connection", _fake_socket({"www.google.com"}))
    assert net.is_online() is False
    monkeypatch.setattr(
        net.socket,
        "create_connection",
        _fake_socket({"www.google.com", "dns.quad9.net"}),
    )
    assert net.is_online() is True


def test_check_hosts_reports_each_server(monkeypatch) -> None:
    monkeypatch.setattr(net.socket, "create_connection", _fake_socket({"www.cloudflare.com"}))
    results = net.check_hosts()
    assert results == {
        "www.google.com": False,
        "www.cloudflare.com": True,
        "dns.quad9.net": False,
    }


def test_wait_for_internet_resumes_when_quorum_returns(monkeypatch) -> None:
    answers = iter(
        [
            {"www.google.com": False, "www.cloudflare.com": False, "dns.quad9.net": False},
            {"www.google.com": True, "www.cloudflare.com": True, "dns.quad9.net": False},
        ]
    )
    monkeypatch.setattr(net, "check_hosts", lambda *a, **k: next(answers))
    monkeypatch.setattr(net.time, "sleep", lambda seconds: None)
    logger = logging.getLogger("bagelvault.tests.net")
    assert net.wait_for_internet(logger) is True


def test_wait_for_internet_stops_on_request(monkeypatch) -> None:
    monkeypatch.setattr(
        net,
        "check_hosts",
        lambda *a, **k: {
            "www.google.com": False,
            "www.cloudflare.com": False,
            "dns.quad9.net": False,
        },
    )
    monkeypatch.setattr(net.time, "sleep", lambda seconds: None)
    logger = logging.getLogger("bagelvault.tests.net")
    assert net.wait_for_internet(logger, should_stop=lambda: True) is False
