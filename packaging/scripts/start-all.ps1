# silent-safe: only Start/Stop/Enable ScheduledTask (no child consoles)
$ErrorActionPreference = 'Stop'

$baselineTasks = @(
  'slackcache-daemon',
  'slackcache-sync-pull'
)

$allTasks = @(
  'slackcache-daemon',
  'slackcache-sync-pull',
  'slackcache-evening-push',
  'slackcache-weekly-pull'
)

$logDir = Join-Path $env:LOCALAPPDATA 'slackcache\logs'
$logPath = Join-Path $logDir 'ops-control.log'
$null = New-Item -ItemType Directory -Path $logDir -Force

function Write-OpLog {
  param([string]$Message)
  $stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
  Add-Content -Path $logPath -Value "[$stamp] [start-all] $Message"
}

Write-OpLog 'BEGIN'
foreach ($name in $allTasks) {
  try {
    $task = Get-ScheduledTask -TaskName $name -ErrorAction Stop
    if ($task.Settings.Enabled -ne $true) {
      Enable-ScheduledTask -TaskName $name -ErrorAction Stop | Out-Null
      Write-OpLog "$name enabled"
    } else {
      Write-OpLog "$name already enabled"
    }
  } catch {
    Write-OpLog "$name enable check error: $($_.Exception.Message)"
  }
}

foreach ($name in $baselineTasks) {
  try {
    Start-ScheduledTask -TaskName $name -ErrorAction Stop
    Write-OpLog "$name start requested"
  } catch {
    Write-OpLog "$name start error: $($_.Exception.Message)"
  }
}
Write-OpLog 'END'
