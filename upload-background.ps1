# Run `bagelvault upload` detached (no visible window), logging to work\logs\archiver.log.
#   .\upload-background.ps1          start it (no-op if already running)
#   .\upload-background.ps1 -Stop   stop the background upload
# Safe to interrupt/resume: overlap is prevented by bagelvault's own lock file,
# and a stopped upload resumes from the first missing file on the next start.
param([switch]$Stop)
$ErrorActionPreference = "Stop"

function Get-BagelUploadProcesses {
    Get-CimInstance Win32_Process -Filter "Name='python.exe' OR Name='pythonw.exe'" |
        Where-Object { $_.CommandLine -match 'bagelvault' -and $_.CommandLine -match '\bupload\b' }
}

if ($Stop) {
    $running = Get-BagelUploadProcesses
    if (-not $running) {
        Write-Host "No background upload is running."
        return
    }
    foreach ($proc in $running) {
        Stop-Process -Id $proc.ProcessId -Force -ErrorAction SilentlyContinue
        Write-Host "Stopped bagelvault upload (PID $($proc.ProcessId)). Rerun upload-background.ps1 to resume."
    }
    return
}

$running = Get-BagelUploadProcesses
if ($running) {
    Write-Host "An upload is already running (PID $($running[0].ProcessId)); not starting a second one."
    return
}

$pythonw = Join-Path $PSScriptRoot ".venv\Scripts\pythonw.exe"
if (-not (Test-Path $pythonw)) {
    throw "Not found: $pythonw. Run .\setup.ps1 first."
}
foreach ($key in "IA_ACCESS_KEY", "IA_SECRET_KEY") {
    if (-not [Environment]::GetEnvironmentVariable($key, "User")) {
        throw "$key is not set in your user environment. Set it once (see README Step 6), then rerun."
    }
}

$proc = Start-Process -FilePath $pythonw `
    -ArgumentList "-m", "bagelvault", "--config", "config.local.toml", "upload" `
    -WorkingDirectory $PSScriptRoot -WindowStyle Hidden -PassThru
Write-Host "Upload started in the background (PID $($proc.Id))."
Write-Host "Log: $PSScriptRoot\work\logs\archiver.log"
Write-Host "Stop anytime with: .\upload-background.ps1 -Stop"
