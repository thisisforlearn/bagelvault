# One-time setup on Windows. Run from anywhere; installs into this folder's .venv.
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$python = Get-Command python -ErrorAction SilentlyContinue
if (-not $python) { throw "python not found on PATH. Install Python >= 3.10 first." }
$version = (& $python.Source -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')").Trim()
if ([version]$version -lt [version]"3.10") { throw "Python >= 3.10 required, found $version" }

if (-not (Test-Path ".venv\Scripts\python.exe")) {
    & $python.Source -m venv .venv
    if ($LASTEXITCODE -ne 0) { throw "venv creation failed" }
}
.\.venv\Scripts\python -m pip install --upgrade pip
if ($LASTEXITCODE -ne 0) { throw "pip upgrade failed" }
.\.venv\Scripts\python -m pip install -r requirements.txt
if ($LASTEXITCODE -ne 0) { throw "requirements install failed" }
.\.venv\Scripts\python -m pip install -e .
if ($LASTEXITCODE -ne 0) { throw "package install failed" }

if (-not (Get-Command ffmpeg -ErrorAction SilentlyContinue) -or -not (Get-Command ffprobe -ErrorAction SilentlyContinue)) {
    winget install --id Gyan.FFmpeg -e --accept-source-agreements --accept-package-agreements
    if ($LASTEXITCODE -ne 0) { throw "winget FFmpeg install failed; install FFmpeg manually from https://ffmpeg.org/download.html" }
    Write-Host "FFmpeg installed. Close and reopen PowerShell so the new PATH applies."
}
if (-not (Get-Command ffmpeg -ErrorAction SilentlyContinue) -or -not (Get-Command ffprobe -ErrorAction SilentlyContinue)) {
    throw "ffmpeg/ffprobe still not found on PATH. Install FFmpeg, reopen PowerShell, and rerun setup."
}
Write-Host "Setup complete. Verify with: .\.venv\Scripts\python -m bagelvault doctor"
