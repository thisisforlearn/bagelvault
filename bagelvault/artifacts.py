# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal

from __future__ import annotations

import json
import logging
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import AppConfig
from .errors import DownloadError, MediaError, YouTubeBlockedError
from .formats import (
    ArchivePlan,
    AudioFormat,
    RenditionPlan,
    VideoFormat,
    alternative_audio_formats,
    alternative_video_formats,
)
from .media import (
    mux_rendition,
    probe_media,
    validate_media,
    write_chapter_metadata,
)
from .metadata import (
    build_item_metadata,
    full_description,
    upload_date_from_info,
    write_metadata_files,
)
from .utils import (
    atomic_write_text,
    check_free_space,
    human_bytes,
    md5_file,
    sha256_file,
)
from .youtube import AuxiliaryFiles, YtDlpClient

ARTIFACT_ORDER = {
    "rights": 0,
    "description": 1,
    "metadata": 2,
    "source_info": 3,
    "chapters": 4,
    "thumbnail": 5,
    "subtitle": 6,
    "video": 7,
    "manifest": 8,
    "checksums": 9,
}


@dataclass(frozen=True)
class Artifact:
    path: Path
    remote_name: str
    kind: str
    sha256: str
    size: int
    description: str
    md5: str = ""  # archive.org listing MD5s: payload proof without downloads

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.remote_name,
            "kind": self.kind,
            "size": self.size,
            "sha256": self.sha256,
            "md5": self.md5,
            "description": self.description,
        }


@dataclass(frozen=True)
class ArchiveBundle:
    video_id: str
    identifier: str
    captured_at: str
    directory: Path
    artifacts: tuple[Artifact, ...]
    plan: ArchivePlan
    warnings: tuple[str, ...]

    @property
    def total_size(self) -> int:
        return sum(artifact.size for artifact in self.artifacts)

    def artifact(self, name: str) -> Artifact | None:
        return next((artifact for artifact in self.artifacts if artifact.remote_name == name), None)

    @property
    def checksum_artifact(self) -> Artifact | None:
        return self.artifact("SHA256SUMS")

    @property
    def manifest_artifact(self) -> Artifact | None:
        return self.artifact("archive-manifest.json")


def _sweep_quarantine(video_root: Path, keep: int = 2) -> None:
    """Bound quarantined .bad* copies: keep only the newest few per file,
    so a deterministically failing video cannot leak GiBs forever."""
    groups: dict[str, list[Path]] = {}
    for path in video_root.rglob("*.bad*"):
        base = re.sub(r"\.bad\d*$", "", path.name)
        groups.setdefault(str(path.parent / base), []).append(path)
    for group in groups.values():
        group.sort(key=lambda p: p.stat().st_mtime, reverse=True)
        for stale in group[keep:]:
            stale.unlink(missing_ok=True)


class BundleBuilder:
    def __init__(self, config: AppConfig, youtube: YtDlpClient, logger: logging.Logger):
        self.config = config
        self.youtube = youtube
        self.logger = logger

    def _require_space(self, estimate_bytes: int) -> None:
        """Refuse a phase whose estimated peak write cannot fit above the reserve."""
        from .utils import disk_free_gib

        if estimate_bytes <= 0:
            return
        free_bytes = disk_free_gib(self.config.downloads_dir) * 1024**3
        reserve_bytes = self.config.min_free_gb * 1024**3
        if free_bytes < estimate_bytes + reserve_bytes:
            raise MediaError(
                f"Not enough disk space for an estimated {human_bytes(estimate_bytes)} write "
                f"({human_bytes(free_bytes)} free, reserve {human_bytes(reserve_bytes)})"
            )

    def build(
        self,
        info: dict[str, Any],
        plan: ArchivePlan,
        *,
        identifier: str,
        captured_at: str,
        auxiliary: AuxiliaryFiles,
    ) -> ArchiveBundle:
        video_id = str(info.get("id") or "")
        if not re.fullmatch(r"[A-Za-z0-9_-]{11}", video_id):
            raise MediaError(f"Cannot build an archive bundle for invalid video ID {video_id!r}")
        video_root = self.config.downloads_dir / video_id
        bundle_dir = video_root / "bundle"
        source_dir = video_root / "source"
        bundle_dir.mkdir(parents=True, exist_ok=True)
        source_dir.mkdir(parents=True, exist_ok=True)
        # Sweep orphaned mux temp files from crashed/killed previous attempts.
        for stale in bundle_dir.glob(".*.tmp*"):
            stale.unlink(missing_ok=True)
        _sweep_quarantine(video_root)
        check_free_space(self.config.downloads_dir, self.config.min_free_gb)

        warnings = list(plan.warnings) + list(auxiliary.warnings)
        source_map: dict[str, Path] = {}
        audio_map: dict[str, Path] = {}
        chapter_metadata = write_chapter_metadata(info, video_root)

        entries: list[RenditionPlan] = list(plan.renditions)
        if plan.master:
            entries.append(plan.master)

        for rendition in entries:
            video_source = self._ensure_video_source(
                video_id,
                rendition.video,
                source_dir,
                source_map,
                _duration_float(info),
                alternatives=alternative_video_formats(info, rendition.video),
            )
            audio_source: Path | None = None
            if rendition.audio is not None:
                audio_source = self._ensure_audio_source(
                    video_id,
                    rendition.audio,
                    source_dir,
                    audio_map,
                    _duration_float(info),
                    alternatives=alternative_audio_formats(info, rendition.audio),
                )
            output = bundle_dir / rendition.filename
            if output.exists():
                try:
                    validate_media(
                        output,
                        expected_codec=rendition.video.codec,
                        expected_width=rendition.video.width,
                        expected_height=rendition.video.height,
                        expected_duration=_duration_float(info),
                        require_audio=True,
                    )
                    self.logger.info("Reusing existing validated output %s", output.name)
                    continue
                except MediaError:
                    # Quarantine, never delete: if the replacement mux then
                    # fails, the old file remains available for inspection.
                    quarantine = _quarantine(output)
                    self.logger.warning(
                        "Quarantined invalid existing output %s -> %s", output.name, quarantine.name
                    )
            check_free_space(self.config.downloads_dir, self.config.min_free_gb)
            self._require_space(
                video_source.stat().st_size
                + (audio_source.stat().st_size if audio_source is not None else 0)
            )
            mux_rendition(
                video_path=video_source,
                audio_path=audio_source,
                chapters_path=chapter_metadata,
                output_path=output,
                container=rendition.container,
                expected_codec=rendition.video.codec,
                expected_width=rendition.video.width,
                expected_height=rendition.video.height,
                expected_duration=_duration_float(info),
                video_has_audio=rendition.video.has_audio,
                audio_codec=rendition.audio.codec if rendition.audio else None,
                metadata=_container_metadata(self.config, info, rendition),
                logger=self.logger,
            )
            check_free_space(self.config.downloads_dir, self.config.min_free_gb)

        auxiliary_outputs = self._copy_auxiliary(auxiliary, bundle_dir)
        metadata_outputs = write_metadata_files(
            self.config,
            info,
            plan,
            bundle_dir,
            identifier=identifier,
            captured_at=captured_at,
            auxiliary_files=auxiliary_outputs,
        )

        payload_files: list[tuple[Path, str, str, str]] = []
        for name in (
            "RIGHTS-AND-ATTRIBUTION.txt",
            "DESCRIPTION.txt",
            "metadata.json",
            "source.info.json",
            "chapters.txt",
        ):
            path = metadata_outputs.get(name)
            if path:
                payload_files.append((path, name, _kind_for_name(name), _file_description(name)))
        if auxiliary_outputs.get("thumbnail.jpg"):
            payload_files.append(
                (
                    auxiliary_outputs["thumbnail.jpg"],
                    "thumbnail.jpg",
                    "thumbnail",
                    "Source thumbnail supplied by YouTube.",
                )
            )
        for name, path in sorted(auxiliary_outputs.items()):
            if name.startswith("captions-"):
                payload_files.append(
                    (
                        path,
                        name,
                        "subtitle",
                        "Captions captured from YouTube at archive time.",
                    )
                )
        for rendition in entries:
            path = bundle_dir / rendition.filename
            payload_files.append(
                (
                    path,
                    rendition.filename,
                    "video",
                    _video_description(rendition),
                )
            )

        payload_artifacts = [
            _artifact(path, name, kind, description)
            for path, name, kind, description in payload_files
        ]
        checksum_lines = [
            f"{artifact.sha256}  {artifact.remote_name}" for artifact in payload_artifacts
        ]
        checksum_path = bundle_dir / "SHA256SUMS"
        atomic_write_text(checksum_path, "\n".join(checksum_lines) + "\n")
        checksum_artifact = _artifact(
            checksum_path,
            "SHA256SUMS",
            "checksums",
            "SHA-256 checksums for all payload files in this item.",
        )

        manifest = _build_manifest(
            config=self.config,
            info=info,
            plan=plan,
            identifier=identifier,
            captured_at=captured_at,
            artifacts=payload_artifacts,
            checksum_artifact=checksum_artifact,
            warnings=warnings,
        )
        manifest_path = bundle_dir / "archive-manifest.json"
        atomic_write_text(
            manifest_path,
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        )
        manifest_artifact = _artifact(
            manifest_path,
            "archive-manifest.json",
            "manifest",
            "Machine-readable manifest describing this preservation item.",
        )

        artifacts = [
            *payload_artifacts,
            manifest_artifact,
            checksum_artifact,
        ]
        artifacts.sort(
            key=lambda artifact: (ARTIFACT_ORDER.get(artifact.kind, 99), artifact.remote_name)
        )
        self.logger.info(
            "Built bundle for %s: %d files, %s",
            video_id,
            len(artifacts),
            human_bytes(sum(artifact.size for artifact in artifacts)),
        )
        return ArchiveBundle(
            video_id=video_id,
            identifier=identifier,
            captured_at=captured_at,
            directory=bundle_dir,
            artifacts=tuple(artifacts),
            plan=plan,
            warnings=tuple(dict.fromkeys(warnings)),
        )

    def _ensure_video_source(
        self,
        video_id: str,
        video: VideoFormat,
        source_dir: Path,
        source_map: dict[str, Path],
        expected_duration: float | None,
        alternatives: tuple[VideoFormat, ...] | list[VideoFormat] = (),
    ) -> Path:
        existing = source_map.get(video.format_id)
        if existing:
            return existing
        # Chosen format first, then same-codec/resolution fallbacks: a
        # format-specific download failure (e.g. HTTP 403 on one format
        # ID) must not fail the whole video when a sibling stream works.
        last_error: Exception | None = None
        for fmt in [video, *alternatives]:
            path = source_dir / (
                f"video-{_safe_component(fmt.format_id, 'format_id')}."
                f"{_safe_component(fmt.ext, 'ext', r'[a-z0-9]{1,8}')}"
            )
            if path.exists():
                try:
                    probe = probe_media(path)
                    if _video_matches(probe, fmt, path, expected_duration):
                        source_map[video.format_id] = path
                        source_map[fmt.format_id] = path
                        return path
                except MediaError:
                    pass
                self.logger.warning("Quarantining invalid partial source %s", path.name)
                _quarantine(path)
            check_free_space(self.config.downloads_dir, self.config.min_free_gb)
            self._require_space(fmt.filesize or 0)
            try:
                downloaded = self.youtube.download_format(
                    video_id,
                    fmt.format_id,
                    path,
                    expected_ext=fmt.ext,
                )
                probe = probe_media(downloaded)
                if not _video_matches(probe, fmt, downloaded, expected_duration):
                    raise MediaError(
                        f"Downloaded source {downloaded.name} does not match the selected "
                        f"{fmt.width}x{fmt.height} {fmt.codec} stream "
                        f"(got {probe.width}x{probe.height} {probe.video_codec}, "
                        f"duration={probe.duration}, expected_duration={expected_duration})"
                    )
            except YouTubeBlockedError:
                raise  # session-wide: fallbacks would fail the same way
            except (DownloadError, MediaError) as exc:
                last_error = exc
                if fmt is not video:
                    self.logger.warning(
                        "Alternative format %s for %s also failed: %s",
                        fmt.format_id,
                        video_id,
                        exc,
                    )
                continue
            if fmt.format_id != video.format_id:
                self.logger.warning(
                    "Using alternative format %s for %s %s instead of %s",
                    fmt.format_id,
                    video_id,
                    fmt.codec,
                    video.format_id,
                )
            source_map[video.format_id] = downloaded
            source_map[fmt.format_id] = downloaded
            return downloaded
        raise MediaError(
            f"No usable video source for {video_id} format {video.format_id}: {last_error}"
        )

    def _ensure_audio_source(
        self,
        video_id: str,
        audio: AudioFormat,
        source_dir: Path,
        audio_map: dict[str, Path],
        expected_duration: float | None,
        alternatives: tuple[AudioFormat, ...] | list[AudioFormat] = (),
    ) -> Path:
        existing = audio_map.get(audio.format_id)
        if existing:
            return existing
        last_error: Exception | None = None
        for fmt in [audio, *alternatives]:
            path = source_dir / (
                f"audio-{_safe_component(fmt.format_id, 'format_id')}."
                f"{_safe_component(fmt.ext, 'ext', r'[a-z0-9]{1,8}')}"
            )
            if path.exists():
                try:
                    probe = probe_media(path, require_video=False)
                    if _audio_matches(probe, fmt, expected_duration):
                        audio_map[audio.format_id] = path
                        audio_map[fmt.format_id] = path
                        return path
                except MediaError:
                    pass
                self.logger.warning("Quarantining invalid partial audio %s", path.name)
                _quarantine(path)
            check_free_space(self.config.downloads_dir, self.config.min_free_gb)
            try:
                downloaded = self.youtube.download_format(
                    video_id,
                    fmt.format_id,
                    path,
                    expected_ext=fmt.ext,
                )
                probe = probe_media(downloaded, require_video=False)
                if not _audio_matches(probe, fmt, expected_duration):
                    raise MediaError(
                        f"Downloaded audio {downloaded.name} does not match the selected stream "
                        f"(codec={probe.audio_codec}, has_audio={probe.has_audio}, "
                        f"duration={probe.duration}, expected_duration={expected_duration})"
                    )
            except YouTubeBlockedError:
                raise
            except (DownloadError, MediaError) as exc:
                last_error = exc
                continue
            if fmt.format_id != audio.format_id:
                self.logger.warning(
                    "Using alternative audio format %s for %s instead of %s",
                    fmt.format_id,
                    video_id,
                    audio.format_id,
                )
            audio_map[audio.format_id] = downloaded
            audio_map[fmt.format_id] = downloaded
            return downloaded
        raise MediaError(
            f"No usable audio source for {video_id} format {audio.format_id}: {last_error}"
        )

    def _copy_auxiliary_atomic(self, source: Path, target: Path) -> Path:
        temp = target.with_name(target.name + ".tmpcopy")
        shutil.copy2(source, temp)
        temp.replace(target)
        return target

    def _copy_auxiliary(
        self,
        auxiliary: AuxiliaryFiles,
        bundle_dir: Path,
    ) -> dict[str, Path]:
        outputs: dict[str, Path] = {}
        if auxiliary.thumbnail and auxiliary.thumbnail.is_file():
            target = bundle_dir / "thumbnail.jpg"
            outputs["thumbnail.jpg"] = self._copy_auxiliary_atomic(auxiliary.thumbnail, target)
        for subtitle in auxiliary.subtitles:
            if not subtitle.is_file() or not subtitle.name.startswith("captions-"):
                continue
            target = bundle_dir / subtitle.name
            outputs[subtitle.name] = self._copy_auxiliary_atomic(subtitle, target)
        return outputs


def build_item_metadata_for_bundle(
    config: AppConfig,
    info: dict[str, Any],
    bundle: ArchiveBundle,
    *,
    archive_status: str = "uploading",
) -> dict[str, Any]:
    return build_item_metadata(
        config,
        info,
        bundle.plan,
        identifier=bundle.identifier,
        captured_at=bundle.captured_at,
        archive_status=archive_status,
    )


def remove_video_workdir(config: AppConfig, video_id: str) -> None:
    root = config.downloads_dir.resolve()
    target = (config.downloads_dir / video_id).resolve()
    if root not in target.parents:
        raise MediaError(f"Refusing to delete path outside work directory: {target}")
    if target.exists():
        shutil.rmtree(target)
        # Never rmdir the parent: that is downloads_dir itself, shared by
        # every video and potentially the --videos-dir the user chose.


def _artifact(path: Path, name: str, kind: str, description: str) -> Artifact:
    if not path.is_file():
        raise MediaError(f"Artifact is missing: {path}")
    if path.stat().st_size <= 0 and kind != "description":
        raise MediaError(f"Artifact is empty: {path}")
    return Artifact(
        path=path,
        remote_name=name,
        kind=kind,
        sha256=sha256_file(path),
        size=path.stat().st_size,
        description=description,
        md5=md5_file(path),
    )


def _build_manifest(
    *,
    config: AppConfig,
    info: dict[str, Any],
    plan: ArchivePlan,
    identifier: str,
    captured_at: str,
    artifacts: list[Artifact],
    checksum_artifact: Artifact,
    warnings: list[str],
) -> dict[str, Any]:
    return {
        "schema": "plainbagel-preservation-bundle/v1",
        "identifier": identifier,
        "video_id": info.get("id"),
        # Deterministic across rebuilds of the same attempt data: pinning to
        # captured_at (not wall-clock now) lets resume skip-by-md5 work.
        "generated_at": captured_at,
        "captured_at": captured_at,
        "source": {
            "url": f"https://www.youtube.com/watch?v={info.get('id')}",
            "channel_url": config.channel_url,
            "title": info.get("title"),
            "upload_date": upload_date_from_info(info),
            "description_file": "DESCRIPTION.txt",
            "description_length": len(full_description(info)),
            "source_metadata_file": "source.info.json",
        },
        "rights": {
            "copyright_holder": f"{config.creator_name} / {config.channel_name}",
            "rights_file": "RIGHTS-AND-ATTRIBUTION.txt",
            "public_domain": False,
            "commercial_license": False,
            "permission_summary_only": True,
        },
        "plan": plan.as_dict(),
        "files": [artifact.as_dict() for artifact in artifacts],
        "checksum_file": checksum_artifact.as_dict(),
        # Warnings end up in a PUBLIC archive.org manifest: never let signed
        # download URLs (with expiring tokens) into them.
        "warnings": [re.sub(r"https?://\S+", "<url>", str(warning)) for warning in warnings],
    }


def _container_metadata(
    config: AppConfig,
    info: dict[str, Any],
    rendition: RenditionPlan,
) -> dict[str, str]:
    video_id = str(info.get("id") or "")
    title = str(info.get("title") or video_id)
    description = (
        f"Non-commercial preservation copy of The Plain Bagel video {video_id}. "
        f"Original: https://www.youtube.com/watch?v={video_id}. "
        "Copyright remains with Richard Coffin / The Plain Bagel. All rights reserved. "
        "Not public domain. No commercial license granted. "
        f"Archiver: {config.archiver_email}."
    )
    date = upload_date_from_info(info)
    metadata = {
        "title": title,
        "artist": f"{config.creator_name} / {config.channel_name}",
        "album": config.channel_name,
        "comment": description,
        "copyright": f"(c) {config.creator_name} / {config.channel_name}. All rights reserved.",
        "encoder": "bagelvault / ffmpeg",
        "genre": "Education",
    }
    if date:
        metadata["date"] = date
    metadata["description"] = (
        f"Archived rendition: requested {rendition.requested_height}p "
        f"{rendition.requested_codec.upper()}, actual {rendition.video.quality_height}p "
        f"{rendition.video.codec.upper()}."
    )
    return metadata


def _safe_component(value: str, what: str, pattern: str = r"[A-Za-z0-9._-]{1,64}") -> str:
    if not re.fullmatch(pattern, value or ""):
        raise MediaError(f"Unsafe {what} from stream metadata: {value!r}")
    return value


def _quarantine(path: Path) -> Path:
    """Rename an invalid file aside instead of deleting it."""
    target = path.with_name(path.name + ".bad")
    counter = 1
    while target.exists():
        counter += 1
        target = path.with_name(f"{path.name}.bad{counter}")
    path.replace(target)
    return target


def _duration_ok(probed: float | None, expected: float | None) -> bool:
    if expected is None:
        return True
    if probed is None:
        return False  # fail closed: missing duration usually means truncation
    return abs(probed - expected) <= max(5.0, expected * 0.02)


def _video_matches(probe, video: VideoFormat, path: Path, expected_duration) -> bool:
    if not (
        probe.video_codec == video.codec
        and probe.width == video.width
        and probe.height == video.height
    ):
        return False
    if not _duration_ok(probe.duration, expected_duration):
        return False
    if video.filesize:
        actual = path.stat().st_size
        # filesize_approx (VBR estimates) can legitimately miss by >5%;
        # give approximate values a wide tolerance (duration still gates).
        fraction = 0.05 if video.filesize_exact else 0.25
        if abs(actual - video.filesize) > max(video.filesize * fraction, 1024 * 1024):
            return False
    return True


def _audio_matches(probe, audio: AudioFormat, expected_duration) -> bool:
    return bool(
        probe.has_audio
        and probe.audio_codec == audio.codec
        and _duration_ok(probe.duration, expected_duration)
    )


def _duration_float(info: dict[str, Any]) -> float | None:
    value = info.get("duration")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _video_description(rendition: RenditionPlan) -> str:
    if rendition.slot == "master":
        return (
            f"Preservation master: best available source stream "
            f"({rendition.video.quality_height}p {rendition.video.codec.upper()}), "
            "remuxed without video re-encoding."
        )
    return (
        f"Requested {rendition.requested_height}p {rendition.requested_codec.upper()} "
        f"rendition, sourced as {rendition.video.quality_height}p "
        f"{rendition.video.codec.upper()}, remuxed without video re-encoding."
    )


def _kind_for_name(name: str) -> str:
    return {
        "RIGHTS-AND-ATTRIBUTION.txt": "rights",
        "DESCRIPTION.txt": "description",
        "metadata.json": "metadata",
        "source.info.json": "source_info",
        "chapters.txt": "chapters",
    }[name]


def _file_description(name: str) -> str:
    return {
        "RIGHTS-AND-ATTRIBUTION.txt": "Copyright, permission, contacts, and source attribution.",
        "DESCRIPTION.txt": "Complete unmodified YouTube description.",
        "metadata.json": "Structured archive and source metadata.",
        "source.info.json": "Complete yt-dlp metadata captured at download time.",
        "chapters.txt": "Chapter timestamps from the source metadata.",
    }[name]
