# bagelvault

Resumable, Kaggle-friendly preservation pipeline for public YouTube videos from
[The Plain Bagel](https://www.youtube.com/@ThePlainBagel), using `yt-dlp`, FFmpeg,
and the Internet Archive.

**Author:** Vaibhav (legal name: Vaibhav Agarwal) — Copyright © 2026 Vaibhav.
Licensed under the GNU General Public License v3: <https://www.gnu.org/licenses/gpl-3.0.en.html>

## Official places this code is available

1. GitHub: <https://github.com/thisisforlearn/bagelvault> (**most up-to-date**)
2. GitLab: <https://gitlab.com/neko-meow/bagelvault>
3. By email request (priority order):
   - a. nekomeowpurr@proton.me
   - b. nekosite@proton.me (backup)

Code can be committed to this project through GitHub.com or by email patch to
the addresses above (priority: nekomeowpurr@proton.me, then
nekosite@proton.me). Suggestions for the project are welcome by email too.

The archive is **non-commercial**, created with the creator's written permission.
The discovery snapshot (`work/state/discovery.json`) also preserves the channel
title, description, ID, URL, and follower count.
All copyright remains with Richard Coffin / The Plain Bagel. The material is
**NOT public domain**, has **no Creative Commons license**, and carries **no
commercial license**. The complete permission correspondence is held privately;
only a permission summary is published.

## Important archive.org policy warning

Internet Archive generally discourages mirroring material that is still online
unless there is a preservation need, and it may remove items or restrict
accounts that do so. Before bulk publication, contact `info@archive.org` and/or
the creator and get the plan cleared. This software cannot grant that clearance.

The target collection does not exist yet. Items currently go to Community Video
(`opensource_movies`) while a dedicated collection is requested. A dedicated
archive.org collection normally requires a list of 50+ related items and an
email request to `info@archive.org`. Use `collection-request` after archiving
enough items, then `migrate-collection` after the collection is created.

## What it archives per video

One archive.org item per video:

```text
theplainbagel-<YouTube video ID>
```

The original case of the YouTube ID is preserved. Each item contains:

- `video-720p-av1.mp4` (or VP9/VP8 WebM fallback at the same resolution)
- `video-480p-av1.mp4` (or VP9/VP8 WebM fallback at the same resolution)

(H.264 renditions were dropped in 2027 to cut bytes ~45%; archive.org
derives its own H.264 preview/derivative files from these. Items
uploaded before the change keep their original file sets.)
- `master-<height>p-<codec>.mp4` or `.webm` — best available source stream
- `DESCRIPTION.txt` — the complete original YouTube description, byte-for-byte
- `RIGHTS-AND-ATTRIBUTION.txt`
- `metadata.json`
- `source.info.json` — complete `yt-dlp` metadata at capture time
- `thumbnail.jpg`
- English captions when available
- `chapters.txt` when available
- `archive-manifest.json`
- `SHA256SUMS`

Video streams are remuxed without video re-encoding. If a requested resolution
or codec is unavailable, the closest lower resolution or the documented codec
fallback is used and the item metadata records the fallback. Audio is copied when
the container allows it and transcoded only when necessary (for example AAC to
Opus for WebM).

## Requirements

- Python 3.10 or newer (Windows or Linux)
- `ffmpeg` and `ffprobe` on `PATH`
- Internet Archive account and S3 keys from
  <https://archive.org/account/s3.php> (only needed for uploading; plain
  downloads work without keys)
- Disk space; a single 4K item can require several GB temporarily. Default reserve
  is 12 GiB (`min_free_gb`).

Downloads always go to the project's own `videos/` folder
(`<project>/videos/<video-id>/`, configurable via `videos_dir` in
`config.toml` or `--videos-dir`) — never to a system temp/C: folder. State and
logs stay in `work/`.

Windows (all inside the project folder, creates `.venv` there):

```powershell
powershell -ExecutionPolicy Bypass -File .\setup.ps1
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Linux:

```bash
pip install -r requirements.txt
pip install -e .
```

For Internet Archive credentials:

```bash
export IA_ACCESS_KEY="..."
export IA_SECRET_KEY="..."
```

YouTube cookies are effectively required for long batches: without them
YouTube starts answering with a "Sign in to confirm you're not a bot"
check and/or HTTP 403 on media downloads after some dozens of videos.
bagelvault detects this, stops the batch at the first blocked video
(without burning its attempts), and tells you how to fix it. Set exactly
one auth source in `config.local.toml` (never commit a cookies file —
`*cookies*.txt` is gitignored):

```toml
cookies_file = "cookies.txt"        # exported from a logged-in browser session
# cookies_from_browser = "firefox"  # alternative: browser yt-dlp reads cookies from
```

By default requests start **anonymous** (`anonymous_first = true`) with a
short pause between videos (`request_delay_seconds`, default 2s) — the
configured cookies are sent automatically only after YouTube blocks an
anonymous request, and then for the rest of that session. If even the
cookie-backed retry is blocked, the batch stops as described above.

For `cookies.txt`: log in to youtube.com, export the cookies with a
"Get cookies.txt LOCALLY" browser extension, and save the file in the
project folder. This is the reliable route on Windows: reading Chrome
cookies directly (`cookies_from_browser = "chrome"`) usually fails with
"Failed to decrypt with DPAPI" (Chrome app-bound encryption, yt-dlp
issue #10927). `YT_COOKIES_FILE` / `YT_COOKIES_FROM_BROWSER` environment
variables work too, as do `--cookies` / `--cookies-from-browser` flags on
`download`, `run`, and `build`. Videos failed by earlier blocked runs
recover with `reset-failed`.

## Commands

Run all commands through the active Python environment. The default config is
`config.toml`. `--config`, `--work-dir`, `--videos-dir` and `--verbose` are
global options and must come **before** the subcommand, e.g.
`python -m bagelvault --videos-dir D:\videos run --batch 10`.

```bash
# Check installed tools, config, archive.org access, and disk space.
python -m bagelvault doctor

# Discover videos, Shorts, and past livestream VODs.
python -m bagelvault discover

# Archive a batch of 10 pending videos (download + upload), then stop cleanly.
# --batch and --limit are aliases; with neither flag, run defaults to 10.
python -m bagelvault run --batch 10

# Test one specific video first. This performs real downloads and uploads.
python -m bagelvault run --batch 1 --only-id OjyPy_4eVdw

# Pause after the current video finishes; resume by clearing the marker.
python -m bagelvault pause
python -m bagelvault resume

# Show local state and completed item links.
python -m bagelvault status

# Retry failed/interrupted items.
python -m bagelvault reset-failed

# Verify published items against their remote manifest and checksums.
python -m bagelvault verify

# Check archive.org even for records still marked pending locally.
python -m bagelvault run --reconcile --limit 10

# Generate the collection request text after 50+ items are complete.
python -m bagelvault collection-request

# After the dedicated collection exists, add complete items to it.
python -m bagelvault migrate-collection --collection theplainbagel-archive
```

`run` protects against two concurrent processes with a lock file. On startup it
resets interrupted in-progress records, checks archive.org first when a previous
attempt exists, and uses remote `archive_status=complete` as the source of truth.
Remote uploads use checksum-based skipping, so a stopped session can be retried.
Local media is removed after successful upload and verification unless
`cleanup_after_upload = false` is set.

Active livestreams and upcoming premieres are recorded and deferred, then retried
on a later run. Private, members-only, and otherwise unavailable videos are not
downloaded. The tool does not bypass DRM, paywalls, or private access.

## Windows 11 beginner guide (step by step)

New to this? Follow these steps in order. Everything happens inside this
project folder — nothing is installed into Windows system folders, and
downloaded videos always stay in the project's `videos\` folder.

### 0. What you need first (one time)

- **Python 3.10 or newer:** download from <https://www.python.org/downloads/>
  and tick **"Add python.exe to PATH"** during setup.
- **FFmpeg** (needed to build the video files): the setup script below
  installs it for you with `winget`. If that fails, install it manually from
  <https://ffmpeg.org/download.html> and reopen PowerShell.

### 1. Open PowerShell in the project folder

Open the project folder (`bagelvault`) in File Explorer, click in the empty
space inside the folder, and choose **"Open in Terminal"** (or hold `Shift`,
right-click → "Open PowerShell window here"). Make sure you see a prompt like
`PS D:\...\bagelvault>`.

### 2. Run the one-time setup

```powershell
powershell -ExecutionPolicy Bypass -File .\setup.ps1
```

This creates a private `.venv` folder in the project and installs everything
into it. It takes a few minutes the first time.

### 3. Turn on the project whenever you use it

PowerShell blocks scripts by default, so allow them for this session only,
then activate the project environment:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
```

When it works, your prompt starts with `(.venv)`. You must do this in every
new PowerShell window before running bagelvault commands. (Not sure? Just use
`.\.venv\Scripts\python.exe -m bagelvault ...` instead of `python ...` and
skip activation.)

### 4. Make your local config (one time)

The shipped `config.toml` has `permission_acknowledged = false` on purpose.
Copy it and flip that one line in **your copy only** (`.local` files are
never uploaded to GitHub/GitLab):

```powershell
Copy-Item config.toml config.local.toml
(notepad config.local.toml)
```

In Notepad, change `permission_acknowledged = false` to `= true`, save, close.
From now on, add `--config config.local.toml` to every command below.

### 5. Check everything works

```powershell
python -m bagelvault --config config.local.toml doctor
```

All lines should say `[OK ]`. The acceptable `[FAIL]`s before Step 6 are
"IA credentials" and "youtube-auth" (set `cookies_file` in
`config.local.toml` as described in Requirements before long batches).

### 6. Save your archive.org keys once (so you never type them again)

Get your personal S3 keys from <https://archive.org/account/s3.php>
(**Access Key** and **Secret Key** — treat them like passwords; never paste
them into files, chat, or GitHub).

Save them into your Windows user environment — from then on, every new
PowerShell window (and `background.ps1`) sees them automatically:

```powershell
[Environment]::SetEnvironmentVariable("IA_ACCESS_KEY", "TYPE-YOUR-ACCESS-KEY-HERE", "User")
[Environment]::SetEnvironmentVariable("IA_SECRET_KEY", "TYPE-YOUR-SECRET-KEY-HERE", "User")
```

`User` (not `Machine`) means: only your account, no admin needed. The keys
live in your Windows account settings — **never inside this project**, so
they cannot be committed or pushed by accident. Close and reopen PowerShell
once so new windows pick them up, then confirm (this prints only lengths,
never the keys):

```powershell
.\.venv\Scripts\python -c "import os; print(len(os.environ.get('IA_ACCESS_KEY','')), len(os.environ.get('IA_SECRET_KEY','')))"
```

Both numbers must be > 0. (Temporary alternative for one session only:
`$env:IA_ACCESS_KEY="..."` — that version forgets the keys when the window
closes.)

### 7. Your first download (test one short video)

```powershell
python -m bagelvault --config config.local.toml download --batch 1 --only-id OjyPy_4eVdw
```

Watch the progress bar. When it finishes, look in `videos\OjyPy_4eVdw\bundle\`
— the finished video files are there. Nothing was uploaded yet.

### 8. Everyday use

```powershell
# Download + upload 10 videos, then stop cleanly (the normal command):
python -m bagelvault --config config.local.toml run --batch 10

# Just download 10 (upload later):
python -m bagelvault --config config.local.toml download --batch 10

# Upload everything already downloaded:
python -m bagelvault --config config.local.toml upload

# See progress counts / what is already archived:
python -m bagelvault --config config.local.toml status
```

Notes that save surprises:

- `run`/`download` stop after the batch size you give (default 10). Run the
  command again for the next batch — it remembers where it stopped.
- If the internet drops mid-video, bagelvault waits, then retries that video
  automatically (partial downloads resume). You do not need to restart it.
- Downloads stop if free disk space falls below `min_free_gb` (default
  12 GiB). Upload what you have, then continue.
- After a successful upload, local copies are deleted
  (`cleanup_after_upload = true`) to save disk. Add `--no-cleanup` to keep them.

### 9. Long unattended runs (overnight)

```powershell
# Keeps working in batches until you pause it:
python -m bagelvault --config config.local.toml auto

# In another PowerShell window, to stop gracefully after the current video:
python -m bagelvault --config config.local.toml pause
python -m bagelvault --config config.local.toml resume
```

To upload the already-downloaded backlog detached (no window, nothing
to babysit), use `powershell -ExecutionPolicy Bypass -File .\upload-background.ps1`
(starts `upload` hidden; `-Stop` stops it). Progress is in
`work\logs\archiver.log`; check anytime with `status`. If archive.org's
listing lags behind a finished upload, the item is parked as
`prepared` and verified on a later pass — no files are re-sent and no
attempt is counted.

Even easier: `powershell -ExecutionPolicy Bypass -File .\background.ps1`
starts `auto` hidden at every logon (it asks for your IA keys once, hidden,
and stores them the same User-env way as Step 6). Remove it with
`.\background.ps1 -Remove`. Logs are in `work\logs\archiver.log`.

### 10. If something goes wrong

| Symptom | Fix |
|---|---|
| `permission ... not acknowledged` | You forgot `--config config.local.toml`, or Step 4's edit didn't save. |
| `IA credentials are missing` | Do Step 6, then close/reopen PowerShell. |
| `s3 is overloaded` / `total_tasks_queued exceeds global_limit` during upload | archive.org S3 is rate-limiting everyone right now, not just you. Files upload one at a time, and a file that reached archive.org despite an overload error is detected and **not** re-uploaded. bagelvault backs off exponentially (60s→300s, up to 4 retries per item, attempts not counted) and stops the batch cleanly if it persists (`overloaded=True`). Just rerun `upload` later — already-uploaded files are skipped by checksum resume. In the meantime, pressing Ctrl+C is safe: the current item stays `downloaded` for the next run. |
| `Sign in to confirm you're not a bot`, or `HTTP Error 403: Forbidden` on every video | YouTube is blocking unauthenticated requests from your IP (new runs stop at the first blocked video and print `blocked=True`). Export a logged-in `cookies.txt` and set `cookies_file = "cookies.txt"` in `config.local.toml` (Chrome `--cookies-from-browser` usually fails DPAPI decryption — see Requirements), then rerun. Recover videos failed by older blocked runs with `reset-failed`. Do **not** switch `ytdlp_extractor_args` back to `tv_simply,android_vr,...` — those now return 403s (verified). |
| `Another archiver process is running` | A previous bagelvault is still open (maybe `auto`). Close it, or `pause` it. |
| `Only X GiB free; stopping` | Free disk space (upload finished videos, then rerun). |
| Command not found / wrong Python | You are in the wrong folder or `.venv` is not activated — redo Step 3. |
| Everything fails | Run `doctor` (Step 5) and read its `[FAIL]` lines — they say exactly what is missing. |

## Windows quick start (short version)

```powershell
powershell -ExecutionPolicy Bypass -File .\setup.ps1
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
python -m bagelvault --config config.local.toml download --batch 10
python -m bagelvault --config config.local.toml run --batch 10
```

## Batch mode

`download` fetches and builds bundles without uploading (no archive.org keys
needed). `upload` sends everything waiting. `run` does download + upload
together. All three accept `--batch N` (alias `--limit N`; pass only one) and
`--only-id`; with no flag, `run` and `download` default to a batch of 10 and
stop cleanly afterwards (`upload` defaults to everything waiting).
`run` pipelines by default (`run_download_lookahead = 1`): the next
item downloads/builds while the current one uploads, using otherwise
idle download bandwidth — bounded so at most ~2 items are on disk at
once, with sources deleted after upload as usual (no extra SSD wear
beyond the files themselves). Set it to `0` for the old sequential run.
Downloads stop when free disk (on the `videos/` drive) drops below
`min_free_gb`; upload, then continue. Local files are deleted after a
successful upload when `cleanup_after_upload = true` (the default).

### Stopping and resuming

Stop anytime with Ctrl+C or `pause` — then just rerun the same command.
Resume guarantees:

- Downloads continue from yt-dlp `.part` files; corrupt fragment
  sidecars left by a hard kill are detected, removed, and retried cleanly.
- Muxing writes a temp file, validates it, then atomically replaces the
  output — an interrupted mux never leaves a half-written rendition, and
  finished renditions are reused without re-muxing.
- A stopped attempt is **refunded**, never counted as a failure, so
  repeated stops cannot exhaust `max_attempts`.
- Uploads skip files already on archive.org (size + MD5), including files
  that landed despite an S3-overload error; an interrupted item resumes
  from its first missing file.
- Already-downloaded bundles upload from cached metadata without
  contacting YouTube again. A `downloaded` record whose local bundle was
  deleted by hand is automatically requeued for download.

## Hugging Face (second archive platform)

Bundles can also be mirrored to a Hugging Face **dataset** — a second
preservation copy, purely for archiving. The dataset card states
explicitly that this material is not for AI training and must not be
used to train, fine-tune, or evaluate AI/ML models; copyright remains
with Richard Coffin / The Plain Bagel under the same non-commercial
permission as the archive.org copy.

Setup (one time):

```powershell
# 1. Create a token with write access at https://huggingface.co/settings/tokens
# 2. Save it in your Windows user environment (like the IA keys in Step 6):
[Environment]::SetEnvironmentVariable("HF_TOKEN", "hf_...", "User")
# 3. In config.local.toml set:
#    huggingface_enabled = true
#    huggingface_repo_id = "neko-i-am-a-cat/theplainbagel-archive"
pip install -r requirements.txt
```

Then either upload the already-downloaded videos to Hugging Face only:

```powershell
python -m bagelvault --config config.local.toml upload-hf
```

or enable it for the normal flow — with `huggingface_enabled = true`,
`run` and `upload` mirror each bundle to Hugging Face first (one folder
per item, `theplainbagel-<video-id>/…`, dataset card written
automatically), and only then upload to archive.org. Files already on
Hugging Face with matching SHA-256 are skipped, landed-despite-error
files are never re-sent, and rate limiting uses the same backoff as
archive.org overloads. `upload-hf` never changes archive.org state, so
it is safe to run before, after, or instead of `upload`.

## Long runs: internet outages and progress

Built for runs that last hours:

- **Health check:** Google, Cloudflare and Quad9 are probed in parallel over
  TCP/443; the machine counts as online when at least 2 of 3 answer (one dead
  server never stalls or falsely triggers an outage). `doctor` shows the
  per-server result.
- **Outage handling:** if the internet drops mid-video, the current video is
  **retried automatically** once connectivity returns — the attempt is not
  counted against `max_attempts`, and the resumable yt-dlp download (`.part`)
  continues instead of restarting from zero. While offline the tool waits
  forever with exponential backoff (10s doubling to a 5-minute cap), checking
  the `pause` marker, so a long unattended run survives overnight outages.
- **Progress bars:** a live bar on the terminal shows per-file download %,
  the overall batch (`x/10`), and an offline countdown. When output is
  redirected to a log file (e.g. `background.ps1`), the bar is replaced by a
  plain progress log line at most once a minute — plus a line per video.

## Unattended mode

- `compare` checks the channel, your folder (SHA-256) and archive.org (SHA-1)
  and writes `work/state/compare.csv`.
- `auto` repeats compare, download and upload, and waits out internet outages.
- `background.ps1` starts `auto` hidden at logon; `-Remove` undoes it.
- `pause` stops it after the current step; `resume` clears that.

## Configuration

See `config.toml`. Example values as shipped (required keys: `channel_url`,
`channel_id`, `channel_name`, `creator_name`, `creator_email`,
`archiver_email`, `work_dir`):

```toml
collection = "opensource_movies"
identifier_prefix = "theplainbagel"
work_dir = "./work"
# videos_dir omitted: defaults to ./videos (sibling of work_dir)
permission_acknowledged = false  # set true LOCALLY (uncommitted) to enable runs
cleanup_after_upload = true
session_minutes = 600
min_free_gb = 12.0
tabs = ["videos", "shorts", "streams"]
subtitle_languages = "en.*"
```

Changing `collection` affects future uploads. Existing items are not moved
automatically; use `migrate-collection` after creating a dedicated collection.

## Kaggle

Use Kaggle Secrets for `IA_ACCESS_KEY` and `IA_SECRET_KEY`; never hard-code them.
The example notebook is `kaggle/bagelvault.ipynb`. Keep the `work`
directory on persistent Kaggle storage if you need local resume state, and save
the notebook output or attach it as a dataset before the session ends. Even
without local state, archive.org checksum skipping and `--reconcile` can recover
completed items. Kaggle sessions are time-limited, so start with `--limit` and
short runs.

## Collection request and migration

`collection-request` generates an email draft and item list. It uses only local
complete records, so run `verify` and make sure item links are live before sending.
The request should go to `info@archive.org`; the current suggested dedicated
collection identifier is `theplainbagel-archive`.

`migrate-collection` adds existing items to a new collection while keeping their
current collection membership. Use `--replace` only after confirming that removing
the old membership is intended. Update `collection` in `config.toml` afterward for
new uploads.

## Tests

```bash
pip install -e .[dev]
pytest
ruff check .
ruff format --check .
ty check bagelvault   # optional type check
```

The test suite covers format selection and fallbacks, vertical Shorts, metadata
and rights preservation, SQLite resume state, FFmpeg muxing and audio fallback,
bundle/checksum construction, archive collision handling, collection requests,
and locks. Real download/mux smoke tests were performed manually with the vertical
Short `OjyPy_4eVdw` and the landscape video `J_389UPEf68`; live archive.org uploads
require the user's S3 credentials and have not been performed in this workspace.

## Documentation

- `docs/archive-org-setup.md` — account, policy clearance, collection request, migration
- `docs/kaggle.md` — Kaggle internet, secrets, persistence, and disk notes

## Contacts

- Creator / rights holder: Richard Coffin `<richard@theplainbagel.com>`
- Archiver: `<nekomeowpurr@proton.me>`
- Internet Archive collection requests: `info@archive.org`
