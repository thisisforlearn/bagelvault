# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Vaibhav Agarwal


class ArchiverError(Exception):
    """Base class for expected archiver failures."""


class ConfigError(ArchiverError):
    pass


class DependencyError(ArchiverError):
    pass


class EnumerationError(ArchiverError):
    pass


class VideoUnavailableError(ArchiverError):
    pass


class VideoLiveError(ArchiverError):
    pass


class VideoUpcomingError(ArchiverError):
    pass


class FormatSelectionError(ArchiverError):
    pass


class DownloadError(ArchiverError):
    pass


class YouTubeBlockedError(EnumerationError, DownloadError):
    """YouTube refuses unauthenticated requests from this IP/session.

    Session-wide (bot check / media 403 / undecryptable browser cookies),
    not a per-video failure: callers must stop the batch, not burn attempts.
    """


class MediaError(ArchiverError):
    pass


class UploadError(ArchiverError):
    pass


class ItemCollisionError(UploadError):
    pass


class UploadVerificationError(UploadError):
    pass


class RemoteIndexingPendingError(UploadVerificationError):
    """Files are uploaded but archive.org's listing has not caught up.

    Not a failure: the item is parked as prepared and verification
    resumes next run without re-sending any file.
    """


class ArchiveOverloadedError(UploadError):
    """archive.org S3 is overloaded/rate-limiting (session-wide).

    Not a per-item failure: callers back off and retry later instead of
    counting an attempt or moving on to hammer the next item.
    """


class StateError(ArchiverError):
    pass


class LockError(ArchiverError):
    pass


class PauseRequested(ArchiverError):
    pass
