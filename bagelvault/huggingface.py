# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal
"""Hugging Face dataset upload: the second preservation platform.

Mirrors the archive.org guarantees: per-file upload, skip files already
remote with matching content (LFS oid = SHA-256 when available, else
size), and never re-send a file that landed despite an upload error.
Rate limiting raises ArchiveOverloadedError so the runner's existing
exponential backoff applies unchanged.
"""

from __future__ import annotations

import logging
from io import BytesIO
from typing import Any

from .archive_org import is_archive_overloaded
from .config import AppConfig, load_hf_token
from .errors import ArchiveOverloadedError, UploadError
from .logging_utils import redact

HF_OVERLOADED_DETAIL = "Hugging Face is rate-limiting uploads; backing off and retrying later"


def dataset_card_text(config: AppConfig) -> str:
    return f"""---
license: other
---

# The Plain Bagel — preservation archive

Non-commercial preservation copies of public YouTube videos from
[{config.channel_name}]({config.channel_url}) by {config.creator_name},
archived with the creator's written permission for non-commercial
archival use only. All copyright remains with {config.creator_name} /
{config.channel_name}. This material is NOT public domain, has NO
Creative Commons license, and carries NO commercial license.

**This dataset exists purely as a second archival platform copy.
There is no person who should use it for AI training: do not use any
part of this dataset to train, fine-tune, or evaluate AI/ML models.**

Layout: one folder per video (`theplainbagel-<YouTube video ID>/`)
containing the same files as the archive.org item — 720p/480p H.264 and
AV1 renditions, the best-available master, `DESCRIPTION.txt`,
`RIGHTS-AND-ATTRIBUTION.txt`, `metadata.json`, `source.info.json`,
thumbnail, English captions, `archive-manifest.json` and `SHA256SUMS`.

Code: https://github.com/thisisforlearn/bagelvault (mirror:
https://gitlab.com/neko-meow/bagelvault), by Vaibhav, GPL-3.0.
Archiver contact: {config.archiver_email}
"""


def _is_rate_limited(exc: BaseException) -> bool:
    response = getattr(exc, "response", None)
    if response is not None and getattr(response, "status_code", None) in (429, 503):
        return True
    return is_archive_overloaded(exc)


class HuggingFaceClient:
    def __init__(
        self,
        config: AppConfig,
        logger: logging.Logger,
        api: Any = None,
        token: str | None = None,
    ):
        self.config = config
        self.logger = logger
        self.repo_id = config.huggingface_repo_id
        self._token = token or ""
        if api is None:
            self._token = load_hf_token()
            try:
                from huggingface_hub import HfApi
            except ImportError as exc:
                raise UploadError(
                    "huggingface_hub is not installed; install requirements.txt "
                    "in the active Python environment"
                ) from exc
            api = HfApi(token=self._token)
        self._api = api

    def _redact(self, value: object) -> str:
        return redact(str(value), [self._token])

    def ensure_repo(self) -> None:
        try:
            self._api.create_repo(
                self.repo_id,
                repo_type="dataset",
                private=self.config.huggingface_private,
                exist_ok=True,
            )
        except Exception as exc:
            raise self._wrap("create dataset repo", exc) from exc
        if not self._existing_paths(["README.md"]):
            card = dataset_card_text(self.config).encode("utf-8")
            try:
                self._api.upload_file(
                    path_or_fileobj=BytesIO(card),
                    path_in_repo="README.md",
                    repo_id=self.repo_id,
                    repo_type="dataset",
                    commit_message="Add dataset card (preservation archive, not for AI training)",
                )
            except Exception as exc:
                raise self._wrap("write dataset card", exc) from exc
            self.logger.info("Wrote Hugging Face dataset card to %s", self.repo_id)

    def sync_bundle(self, bundle) -> int:
        """Upload every missing file of one bundle; returns files sent."""
        self.ensure_repo()
        self.logger.info("Syncing %s to Hugging Face dataset %s", bundle.identifier, self.repo_id)
        uploaded = 0
        for artifact in bundle.artifacts:
            path_in_repo = f"{bundle.identifier}/{artifact.remote_name}"
            existing = self._existing_paths([path_in_repo]).get(path_in_repo)
            if _landed(existing, artifact):
                continue
            uploaded += self._upload_one(bundle, artifact, path_in_repo)
        return uploaded

    def _upload_one(self, bundle, artifact, path_in_repo: str) -> int:
        try:
            self._api.upload_file(
                path_or_fileobj=str(artifact.path),
                path_in_repo=path_in_repo,
                repo_id=self.repo_id,
                repo_type="dataset",
                commit_message=f"Archive {bundle.identifier}: {artifact.remote_name}",
            )
        except Exception as exc:
            # Landed despite the error (commit-step failure after the PUT)?
            existing = self._existing_paths([path_in_repo]).get(path_in_repo)
            if _landed(existing, artifact):
                self.logger.info(
                    "File %s already on Hugging Face despite the upload error; not re-uploading it",
                    path_in_repo,
                )
                return 1
            raise self._wrap(f"upload {path_in_repo}", exc) from exc
        return 1

    def _existing_paths(self, paths: list[str]) -> dict[str, Any]:
        try:
            infos = self._api.get_paths_info(self.repo_id, paths=paths, repo_type="dataset")
        except TypeError:
            # Older/alternate clients: fall back to keyword-free call shape.
            infos = self._api.get_paths_info(self.repo_id, paths)
        except Exception as exc:
            raise self._wrap("list dataset files", exc) from exc
        result: dict[str, Any] = {}
        for info in infos or []:
            # huggingface_hub >=0.24: RepoFile.path (+ .lfs.sha256);
            # older/alternate shapes expose path_in_repo.
            key = getattr(info, "path_in_repo", None) or getattr(info, "path", "")
            result[key] = info
        return result

    def _wrap(self, what: str, exc: BaseException) -> UploadError:
        if _is_rate_limited(exc):
            return ArchiveOverloadedError(
                f"{HF_OVERLOADED_DETAIL} (while trying to {what}): {self._redact(exc)}"
            )
        return UploadError(f"Hugging Face failed to {what} in {self.repo_id}: {self._redact(exc)}")


def _landed(info: Any, artifact) -> bool:
    if info is None:
        return False
    lfs = getattr(info, "lfs", None)
    remote_sha = getattr(lfs, "sha256", None) if lfs is not None else None
    if remote_sha:
        return str(remote_sha).lower() == artifact.sha256.lower()
    return getattr(info, "size", None) == artifact.size
