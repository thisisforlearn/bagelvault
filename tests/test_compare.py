# SPDX-License-Identifier: GPL-3.0-or-later

from __future__ import annotations

import hashlib

from plainbagel_archiver.compare import check_local, classify_remote


def test_local_and_remote_hashes(tmp_path) -> None:
    (tmp_path / "a.bin").write_bytes(b"abc")
    (tmp_path / "SHA256SUMS").write_text(f"{hashlib.sha256(b'abc').hexdigest()}  a.bin\n")
    assert check_local(tmp_path) == ("ok", [])
    files = [
        {"name": p.name, "sha1": hashlib.sha1(p.read_bytes()).hexdigest()}
        for p in tmp_path.iterdir()
    ]
    item = {"metadata": {"youtube_id": "v", "archive_status": "complete"}, "files": files}
    assert classify_remote(item, "v", tmp_path, "ok") == "live"
    files[0]["sha1"] = "0"
    assert classify_remote(item, "v", tmp_path, "ok") == "different"
    assert classify_remote({}, "v", tmp_path, "ok") == "missing"
    assert classify_remote(None, "v", tmp_path, "ok") == "unknown"
    (tmp_path / "a.bin").write_bytes(b"x")
    assert check_local(tmp_path) == ("corrupt", ["a.bin"])
