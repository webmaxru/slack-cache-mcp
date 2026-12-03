# Stop all slackcache scheduled tasks, then reap this product's leftover processes.
# Silent-safe: only ScheduledTask cmdlets, CIM queries and a handle-verified process kill (no child consoles).
#
#   -IncludeMcp  also stop `slackcache mcp` trees that a live MCP client (Cursor) still owns
#   -DryRun      log and print what would be stopped without stopping it
#   -Repo        checkout path (default: SLACKCACHE_REPO, repo-path.txt, or enclosing checkout)
param(
  [string]$Repo = '',
  [switch]$IncludeMcp,
  [switch]$DryRun,
  [int]$TaskWaitSeconds = 20
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'stop-orphans.ps1')

$taskNames = @(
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
  Add-Content -Path $logPath -Value "[$stamp] [stop-all] $Message"
}

function Get-ProcessTable {
  Get-CimInstance Win32_Process | Select-Object ProcessId, ParentProcessId, Name, CommandLine, CreationDate
}

Write-OpLog 'BEGIN'
foreach ($name in $taskNames) {
  try {
    $task = Get-ScheduledTask -TaskName $name -ErrorAction Stop
    if ($task.State -eq 'Running') {
      if ($DryRun) {
        Write-OpLog "$name would stop (dry run)"
      } else {
        Stop-ScheduledTask -TaskName $name -ErrorAction Stop
        Write-OpLog "$name stop requested"
      }
    } else {
      Write-OpLog "$name already $($task.State)"
    }
  } catch {
    Write-OpLog "$name error: $($_.Exception.Message)"
  }
}

if (-not $DryRun) {
  $deadline = (Get-Date).AddSeconds($TaskWaitSeconds)
  do {
    $running = @($taskNames | Where-Object {
      $t = Get-ScheduledTask -TaskName $_ -ErrorAction SilentlyContinue
      $t -and $t.State -eq 'Running'
    })
    if ($running.Count -eq 0) { break }
    Start-Sleep -Milliseconds 500
  } while ((Get-Date) -lt $deadline)
  if ($running.Count -gt 0) { Write-OpLog ("tasks still Running after wait: " + ($running -join ',')) }
}

$exitCode = 0
try {
  $repoPath = Resolve-SlackcacheRepo -Repo $Repo
  $scriptsDirs = @($PSScriptRoot, (Join-Path $env:LOCALAPPDATA 'slackcache\scripts'))
  $table = @(Get-ProcessTable)
  $protectedPids = Get-SelfAndAncestorPids -Processes $table
  $targets = @(Get-SlackcacheKillList -Processes $table -Repo $repoPath -ScriptsDir $scriptsDirs `
      -ProtectedPids $protectedPids -IncludeMcp:$IncludeMcp)
  if ($targets.Count -eq 0) {
    Write-OpLog 'no leftover slackcache processes'
  } else {
    Write-OpLog ("leftover processes: " + (($targets | ForEach-Object { "$($_.ProcessId):$($_.Name)" }) -join ','))
    if ($DryRun) {
      $targets | ForEach-Object { Write-Output "would stop $($_.ProcessId) $($_.Name)" }
    } else {
      foreach ($t in $targets) {
        try {
          $result = Stop-VerifiedProcess -Target $t
          Write-OpLog "$result $($t.ProcessId) $($t.Name)"
        } catch {
          Write-OpLog "stop $($t.ProcessId) $($t.Name) error: $($_.Exception.Message)"
        }
      }
      Start-Sleep -Milliseconds 500
      $after = @(Get-ProcessTable)
      $left = @(Get-SlackcacheKillList -Processes $after -Repo $repoPath -ScriptsDir $scriptsDirs `
          -ProtectedPids $protectedPids -IncludeMcp:$IncludeMcp)
      if ($left.Count -gt 0) {
        Write-OpLog ("survivors: " + (($left | ForEach-Object { "$($_.ProcessId):$($_.Name)" }) -join ','))
        $exitCode = 2
      }
    }
  }
} catch {
  Write-OpLog "orphan sweep error: $($_.Exception.Message)"
  $exitCode = 1
}
Write-OpLog 'END'
exit $exitCode
