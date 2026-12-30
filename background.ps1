# Run the archiver hidden at every logon.  Remove with: .\background.ps1 -Remove
param([switch]$Remove)
$ErrorActionPreference = "Stop"
$name = "arch-yt"
if ($Remove) {
    Stop-ScheduledTask -TaskName $name
    Unregister-ScheduledTask -TaskName $name -Confirm:$false
    return
}
foreach ($key in "IA_ACCESS_KEY", "IA_SECRET_KEY") {
    if (-not [Environment]::GetEnvironmentVariable($key, "User")) {
        $value = Read-Host "Enter $key"
        [Environment]::SetEnvironmentVariable($key, $value, "User")
        Set-Item "env:$key" $value
    }
}
$python = Join-Path $PSScriptRoot ".venv\Scripts\pythonw.exe"
$action = New-ScheduledTaskAction -Execute $python -Argument "-m plainbagel_archiver auto" -WorkingDirectory $PSScriptRoot
$trigger = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 99 -RestartInterval (New-TimeSpan -Minutes 5)
Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null
Start-ScheduledTask -TaskName $name
Write-Host "Running in the background. Log: work\logs\archiver.log"
