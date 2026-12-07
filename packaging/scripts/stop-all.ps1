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

function Test-TargetSurvived {
  param($Target, $After)
  foreach ($p in $After) {
    if ([int]$p.ProcessId -ne [int]$Target.ProcessId) { continue }
    if (-not $Target.CreationDate) { return $true }
    $snap = ConvertTo-ComparableTime $Target.CreationDate
    $live = ConvertTo-ComparableTime $p.CreationDate
    if ($null -ne $snap -and $null -ne $live -and $snap.Ticks -eq $live.Ticks) { return $true }
  }
  return $false
}

Write-OpLog 'BEGIN'
$taskFailures = 0
$registeredTasks = New-Object System.Collections.ArrayList
foreach ($name in $taskNames) {
  try {
    $task = Get-ScheduledTask -TaskName $name -ErrorAction Stop
    [void]$registeredTasks.Add($name)
  } catch {
    if ($_.FullyQualifiedErrorId -like 'NoMatchingMSFT_ScheduledTaskObjectsFound,*') {
      Write-OpLog "$name not installed: $($_.Exception.Message)"
    } else {
      Write-OpLog "$name task lookup error: $($_.Exception.Message)"
      $taskFailures++
    }
    continue
  }
  try {
    if (-not $DryRun) {
      # Disable first so the 5-minute daemon repetition cannot respawn during the sweep.
      if ($task.Settings.Enabled) {
        Disable-ScheduledTask -TaskName $name -ErrorAction Stop | Out-Null
        Write-OpLog "$name disabled"
      } else {
        Write-OpLog "$name already disabled"
      }
    }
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
    Write-OpLog "$name disable/stop error: $($_.Exception.Message)"
    $taskFailures++
  }
}

if (-not $DryRun) {
  $deadline = (Get-Date).AddSeconds($TaskWaitSeconds)
  $pollFailures = @{}
  do {
    $running = New-Object System.Collections.ArrayList
    foreach ($registeredName in $registeredTasks) {
      try {
        $t = Get-ScheduledTask -TaskName $registeredName -ErrorAction Stop
        if ($t.State -eq 'Running') { [void]$running.Add($registeredName) }
      } catch {
        if (-not $pollFailures.ContainsKey($registeredName)) {
          Write-OpLog "$registeredName status check error: $($_.Exception.Message)"
          $pollFailures[$registeredName] = $true
          $taskFailures++
        }
      }
    }
    if ($running.Count -eq 0) { break }
    Start-Sleep -Milliseconds 500
  } while ((Get-Date) -lt $deadline)
  if ($running.Count -gt 0) {
    Write-OpLog ("tasks still Running after wait: " + ($running -join ','))
    $taskFailures++
  }
}

$exitCode = 0
if ($taskFailures -gt 0) {
  Write-OpLog "task disable/stop failures: $taskFailures"
  $exitCode = 3
}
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
      $failed = @()
      foreach ($t in $targets) {
        try {
          $result = Stop-VerifiedProcess -Target $t
          Write-OpLog "$result $($t.ProcessId) $($t.Name)"
          if ($result -eq 'changed') { $failed += $t }
        } catch {
          Write-OpLog "stop $($t.ProcessId) $($t.Name) error: $($_.Exception.Message)"
          $failed += $t
        }
      }
      Start-Sleep -Milliseconds 500
      $after = @(Get-ProcessTable)
      $survivors = @($targets | Where-Object { Test-TargetSurvived -Target $_ -After $after })
      $left = @(Get-SlackcacheKillList -Processes $after -Repo $repoPath -ScriptsDir $scriptsDirs `
          -ProtectedPids $protectedPids -IncludeMcp:$IncludeMcp)
      if ($survivors.Count -gt 0 -or $left.Count -gt 0 -or $failed.Count -gt 0) {
        $bits = @()
        if ($survivors.Count -gt 0) {
          $bits += ("original survivors: " + (($survivors | ForEach-Object { "$($_.ProcessId):$($_.Name)" }) -join ','))
        }
        if ($left.Count -gt 0) {
          $bits += ("new leftovers: " + (($left | ForEach-Object { "$($_.ProcessId):$($_.Name)" }) -join ','))
        }
        if ($failed.Count -gt 0) {
          $bits += ("identity failures: " + (($failed | ForEach-Object { "$($_.ProcessId):$($_.Name)" }) -join ','))
        }
        Write-OpLog ($bits -join '; ')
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
