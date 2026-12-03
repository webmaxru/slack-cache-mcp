# Shared helper (dot-source): find slackcache processes that outlive their scheduled tasks.
# ASCII only so Windows PowerShell 5.1 reads it correctly without a BOM.

function Resolve-SlackcacheRepo {
  param([string]$Repo = '')
  $candidates = @()
  if ($Repo) { $candidates += $Repo }
  if ($env:SLACKCACHE_REPO) { $candidates += $env:SLACKCACHE_REPO }
  $marker = Join-Path $PSScriptRoot 'repo-path.txt'
  if (Test-Path -LiteralPath $marker) {
    $candidates += (Get-Content -LiteralPath $marker -TotalCount 1)
  }
  # Running from a checkout: <repo>\packaging\scripts
  $candidates += (Join-Path $PSScriptRoot '..\..')
  foreach ($c in $candidates) {
    if ($c -and (Test-Path -LiteralPath (Join-Path $c 'pyproject.toml'))) {
      return (Resolve-Path -LiteralPath $c).ProviderPath.TrimEnd('\')
    }
  }
  throw 'Cannot resolve slackcache repo: pass -Repo, set SLACKCACHE_REPO, or write repo-path.txt next to the scripts.'
}

function Test-ProcessAlive {
  # A parent pid only counts if that process is older than the child (guards pid reuse).
  param($ByPid, $Child)
  $parent = $ByPid[[int]$Child.ParentProcessId]
  if ($null -eq $parent) { return $false }
  if ($parent.CreationDate -and $Child.CreationDate -and ($parent.CreationDate -gt $Child.CreationDate)) {
    return $false
  }
  return $true
}

function Get-SlackcacheKillList {
  <#
    Returns process records (leaf-first) that belong to this product only.

    A process belongs to the product when its command line references this checkout's
    .venv\Scripts\slackcache*, a uv.exe launch of slackcache with --directory <repo>, the
    daemon-silent.vbs wscript launcher, or one of the known scheduled .ps1 scripts in
    ScriptsDir. Everything below such a process (e.g. the hidden powershell the VBS starts,
    which carries only an encoded command) is included.

    `slackcache mcp` trees are owned by the MCP client (Cursor). They are kept unless
    IncludeMcp is set or the tree is truly orphaned (its parent process is gone).
  #>
  param(
    [Parameter(Mandatory = $true)] $Processes,
    [Parameter(Mandatory = $true)][string]$Repo,
    [string]$ScriptsDir = '',
    [int[]]$ProtectedPids = @(),
    [switch]$IncludeMcp
  )

  $Processes = @($Processes | ForEach-Object { $_ })
  $repoNorm = $Repo.TrimEnd('\').ToLowerInvariant()
  $venvScripts = "$repoNorm\.venv\scripts\slackcache"
  $scriptNames = @('sync-pull.ps1', 'evening-snapshot-push.ps1', 'weekly-pull-note.ps1', 'daemon-run.ps1')
  $scriptsNorm = if ($ScriptsDir) { $ScriptsDir.TrimEnd('\').ToLowerInvariant() } else { '' }

  $byPid = @{}
  foreach ($p in $Processes) { $byPid[[int]$p.ProcessId] = $p }
  $children = @{}
  foreach ($p in $Processes) {
    $k = [int]$p.ParentProcessId
    if (-not $children.ContainsKey($k)) { $children[$k] = New-Object System.Collections.ArrayList }
    [void]$children[$k].Add($p)
  }

  $matched = @{}
  foreach ($p in $Processes) {
    $cmd = if ($p.CommandLine) { ([string]$p.CommandLine).ToLowerInvariant() } else { '' }
    $name = if ($p.Name) { ([string]$p.Name).ToLowerInvariant() } else { '' }
    $hit = $false
    if ($cmd.Contains($venvScripts)) { $hit = $true }
    elseif ($name -eq 'wscript.exe' -and $cmd.Contains('daemon-silent.vbs')) { $hit = $true }
    elseif ($name -eq 'uv.exe' -and $cmd.Contains($repoNorm) -and $cmd -match '\bslackcache\b') { $hit = $true }
    elseif ($scriptsNorm -and ($name -eq 'powershell.exe' -or $name -eq 'pwsh.exe') -and $cmd.Contains($scriptsNorm)) {
      foreach ($s in $scriptNames) { if ($cmd.Contains($s)) { $hit = $true; break } }
    }
    if ($hit) { $matched[[int]$p.ProcessId] = $true }
  }

  $protected = @{}
  foreach ($x in $ProtectedPids) { $protected[[int]$x] = $true }

  $kill = @{}
  foreach ($id in @($matched.Keys)) {
    $p = $byPid[$id]
    $parentMatched = $matched.ContainsKey([int]$p.ParentProcessId) -and (Test-ProcessAlive $byPid $p)
    if ($parentMatched) { continue }

    $tree = New-Object System.Collections.ArrayList
    $queue = New-Object System.Collections.Queue
    $queue.Enqueue($p)
    while ($queue.Count -gt 0) {
      $cur = $queue.Dequeue()
      [void]$tree.Add($cur)
      if ($children.ContainsKey([int]$cur.ProcessId)) {
        foreach ($c in $children[[int]$cur.ProcessId]) {
          if ([int]$c.ProcessId -ne [int]$cur.ProcessId) { $queue.Enqueue($c) }
        }
      }
    }

    $isMcp = $false
    foreach ($t in $tree) {
      $c = if ($t.CommandLine) { ([string]$t.CommandLine).ToLowerInvariant() } else { '' }
      if ($c -match 'slackcache(\.exe)?"?\s+mcp\b') { $isMcp = $true; break }
    }
    if ($isMcp -and -not $IncludeMcp -and (Test-ProcessAlive $byPid $p)) { continue }

    $anyProtected = $false
    foreach ($t in $tree) { if ($protected.ContainsKey([int]$t.ProcessId)) { $anyProtected = $true } }
    if ($anyProtected) { continue }

    foreach ($t in $tree) { $kill[[int]$t.ProcessId] = $t }
  }

  # Leaf-first: deeper (younger) processes sort before their ancestors.
  $depth = @{}
  function Get-Depth($id) {
    if ($depth.ContainsKey($id)) { return $depth[$id] }
    $d = 0
    $cur = $byPid[$id]
    $guard = 0
    while ($cur -and $byPid.ContainsKey([int]$cur.ParentProcessId) -and $guard -lt 64) {
      $d++; $guard++
      $cur = $byPid[[int]$cur.ParentProcessId]
    }
    $depth[$id] = $d
    return $d
  }
  return @($kill.Values | Sort-Object { -1 * (Get-Depth ([int]$_.ProcessId)) })
}

function Get-SelfAndAncestorPids {
  param($Processes)
  $byPid = @{}
  foreach ($p in $Processes) { $byPid[[int]$p.ProcessId] = $p }
  $ids = New-Object System.Collections.ArrayList
  $cur = [int]$PID
  $guard = 0
  while ($cur -gt 0 -and $guard -lt 64) {
    [void]$ids.Add($cur)
    $guard++
    if (-not $byPid.ContainsKey($cur)) { break }
    $cur = [int]$byPid[$cur].ParentProcessId
  }
  return @($ids)
}
