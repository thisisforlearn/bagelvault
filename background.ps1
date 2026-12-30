# Run the archiver hidden at every logon.  Remove with: .\background.ps1 -Remove
param([switch]$Remove)
$ErrorActionPreference = "Stop"
$name = "bagelvault"
if ($Remove) {
    try { Stop-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue } catch {}
    try { Unregister-ScheduledTask -TaskName $name -Confirm:$false -ErrorAction SilentlyContinue } catch {}
    foreach ($key in "IA_ACCESS_KEY", "IA_SECRET_KEY") {
        [Environment]::SetEnvironmentVariable($key, $null, "User")
    }
    Write-Host "Removed background task and cleared saved IA keys from your user environment."
    return
}
foreach ($key in "IA_ACCESS_KEY", "IA_SECRET_KEY") {
    if (-not [Environment]::GetEnvironmentVariable($key, "User")) {
        $secure = Read-Host "Enter $key (hidden)" -AsSecureString
        $plain = [System.Net.NetworkCredential]::new("", $secure).Password
        [Environment]::SetEnvironmentVariable($key, $plain, "User")
        Set-Item "env:$key" $plain
    }
}
$python = Join-Path $PSScriptRoot ".venv\Scripts\pythonw.exe"
if (-not (Test-Path $python)) {
    throw "Not found: $python. Run .\setup.ps1 first."
}
$action = New-ScheduledTaskAction -Execute $python -Argument "-m bagelvault auto" -WorkingDirectory $PSScriptRoot
$trigger = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 99 -RestartInterval (New-TimeSpan -Minutes 5)
Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null
Start-ScheduledTask -TaskName $name
Write-Host "Running in the background. Log: work\logs\archiver.log"
