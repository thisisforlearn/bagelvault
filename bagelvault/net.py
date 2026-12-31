# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal
"""Connectivity, progress bar and background-process helpers.

Online detection checks Google, Cloudflare and Quad9 over TCP/443 (ICMP
ping is frequently blocked by firewalls/routers, TCP/443 to these hosts is
not). Checks run in parallel and only a quorum is required, so one dead
server can never stall detection or falsely report an outage.
"""

from __future__ import annotations

import logging
import os
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

# ~100%-uptime public services, checked on TCP/443.
HEALTH_HOSTS: tuple[tuple[str, int], ...] = (
    ("www.google.com", 443),
    ("www.cloudflare.com", 443),
    ("dns.quad9.net", 443),
)
HEALTH_QUORUM = 2
DEFAULT_CHECK_TIMEOUT = 5.0
INITIAL_BACKOFF_SECONDS = 10
MAX_BACKOFF_SECONDS = 300

# stops console windows flashing when running in the background on Windows
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

_last_progress_log: dict[str, float] = {}
_last_progress_fraction: dict[str, float] = {}
_console_suppressed = False


def set_console_suppressed(suppressed: bool) -> None:
    """Silence TTY progress writes while a dashboard owns the terminal."""
    global _console_suppressed
    _console_suppressed = suppressed


def _reachable(host: str, port: int, timeout: float) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def check_hosts(
    hosts: Iterable[tuple[str, int]] = HEALTH_HOSTS,
    *,
    timeout: float = DEFAULT_CHECK_TIMEOUT,
) -> dict[str, bool]:
    """Probe every host in parallel; returns {host: reachable}.

    Each future is awaited with a hard timeout and the pool is shut down
    without waiting, so a wedged DNS resolution (which socket timeouts do
    not bound on Windows) can never hang the caller past ~timeout seconds.
    """
    targets = list(dict.fromkeys(hosts))
    if not targets:
        return {}
    results: dict[str, bool] = dict.fromkeys((host for host, _ in targets), False)
    pool = ThreadPoolExecutor(max_workers=len(targets))
    try:
        futures = {pool.submit(_reachable, host, port, timeout): host for host, port in targets}
        for future, host in futures.items():
            try:
                results[host] = bool(future.result(timeout=timeout + 1))
            except Exception:
                results[host] = False
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    return results


def is_online(
    hosts: Iterable[tuple[str, int]] = HEALTH_HOSTS,
    *,
    quorum: int = HEALTH_QUORUM,
    timeout: float = DEFAULT_CHECK_TIMEOUT,
) -> bool:
    """True when at least `quorum` health hosts answer (parallel TCP check)."""
    targets = list(dict.fromkeys(hosts))
    if not targets:
        return False
    results = check_hosts(targets, timeout=timeout)
    return sum(results.values()) >= min(quorum, len(results))


def wait_for_internet(
    logger: logging.Logger,
    *,
    should_stop: Callable[[], bool] | None = None,
    deadline: float | None = None,
) -> bool:
    """Wait (forever, with backoff) until the health quorum answers.

    Shows a progress bar on a terminal (and throttled log lines when
    redirected) so a long unattended run stays observable. `deadline` is a
    `time.monotonic()` value. Returns False when `should_stop` (e.g. the
    PAUSE marker) or the deadline asks us to stop waiting — both are checked
    before the first probe and again before any success return.
    """
    delay = INITIAL_BACKOFF_SECONDS
    attempt = 0
    while True:
        if should_stop is not None and should_stop():
            logger.warning("Stop requested while waiting for internet")
            return False
        if deadline is not None and time.monotonic() >= deadline:
            logger.warning("Session deadline reached while waiting for internet")
            return False
        results = check_hosts()
        reachable = [host for host, ok in results.items() if ok]
        if len(reachable) >= HEALTH_QUORUM:
            if should_stop is not None and should_stop():
                logger.warning("Stop requested while waiting for internet")
                return False
            if attempt:
                logger.info("Internet back (%s reachable); resuming", ", ".join(reachable))
            return True
        attempt += 1
        logger.warning(
            "No internet (reachable: %s); next check in %ds (attempt %d)",
            ", ".join(reachable) or "none",
            delay,
            attempt,
        )
        waited = 0
        while waited < delay:
            if should_stop is not None and should_stop():
                logger.warning("Stop requested while waiting for internet")
                return False
            if deadline is not None and time.monotonic() >= deadline:
                logger.warning("Session deadline reached while waiting for internet")
                return False
            progress("Waiting for internet", waited, delay, logger)
            time.sleep(1)
            waited += 1
        progress("Waiting for internet", 1, 1, logger)
        delay = min(delay * 2, MAX_BACKOFF_SECONDS)


def progress(
    label: str,
    done: float,
    total: float,
    logger: logging.Logger | None = None,
) -> None:
    """Draw a one-line bar on a TTY; otherwise log at most one line/60s."""
    if total <= 0:
        return
    fraction = min(max(done / total, 0.0), 1.0)
    previous = _last_progress_fraction.get(label, 0.0)
    if _console_suppressed:
        _last_progress_fraction[label] = fraction
        return
    stream = sys.stderr
    if stream is not None and stream.isatty():
        try:
            bar = ("#" * int(fraction * 30)).ljust(30, "-")
            stream.write(f"\r{label[:24]:24s} [{bar}] {fraction:6.1%}")
            # yt-dlp emits a 100% PB line per fragment: newline only on the
            # transition to complete, not on every repeated 100% line.
            if fraction >= 1 and previous < 1:
                stream.write("\n")
            _last_progress_fraction[label] = fraction
            stream.flush()
        except OSError:
            pass  # a closed console must never abort a long download
        return
    if logger is not None:
        now = time.monotonic()
        completed_now = fraction >= 1 and previous < 1
        _last_progress_fraction[label] = fraction
        if completed_now or (fraction < 1 and now - _last_progress_log.get(label, 0.0) >= 60):
            if len(_last_progress_log) > 1000:
                _last_progress_log.clear()
                _last_progress_fraction.clear()
            _last_progress_log[label] = now
            logger.info("Progress %s: %.1f%% (%s/%s)", label, fraction * 100, done, total)


def keep_awake() -> None:
    """Ask Windows not to sleep while this process is running."""
    if os.name == "nt":
        import ctypes

        ctypes.windll.kernel32.SetThreadExecutionState(0x80000000 | 0x00000001)


def clear_awake() -> None:
    """Undo keep_awake() so Windows power settings apply again."""
    if os.name == "nt":
        import ctypes

        ctypes.windll.kernel32.SetThreadExecutionState(0x80000000)
