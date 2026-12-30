# SPDX-License-Identifier: GPL-3.0-or-later
"""Connectivity, progress bar and background-process helpers."""

from __future__ import annotations

import logging
import os
import socket
import subprocess
import sys
import time

HOSTS = ("www.youtube.com", "archive.org")
# stops console windows flashing when running in the background on Windows
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def is_online() -> bool:
    for host in HOSTS:
        try:
            with socket.create_connection((host, 443), timeout=10):
                pass
        except OSError:
            return False
    return True


def wait_for_internet(logger: logging.Logger) -> None:
    delay = 10
    while not is_online():
        logger.warning("No internet; checking again in %ds", delay)
        time.sleep(delay)
        delay = min(delay * 2, 300)


def progress(label: str, done: float, total: float) -> None:
    """Draw a one-line bar; silent when there is no terminal."""
    stream = sys.stderr
    if total <= 0 or stream is None or not stream.isatty():
        return
    fraction = min(max(done / total, 0.0), 1.0)
    bar = ("#" * int(fraction * 30)).ljust(30, "-")
    stream.write(f"\r{label[:24]:24s} [{bar}] {fraction:6.1%}")
    if fraction >= 1:
        stream.write("\n")
    stream.flush()


def keep_awake() -> None:
    """Ask Windows not to sleep while this process is running."""
    if os.name == "nt":
        import ctypes

        ctypes.windll.kernel32.SetThreadExecutionState(0x80000000 | 0x00000001)
