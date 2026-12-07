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

function ConvertTo-NormalizedPath {
  param([string]$Path)
  if ($null -eq $Path) { return '' }
  return $Path.Trim().Trim('"').Replace('/', '\').TrimEnd('\').ToLowerInvariant()
}

function Split-WindowsCommandLine {
  # Quote-aware split of a Windows command line into tokens (quotes removed).
  param([string]$CommandLine)
  if (-not $CommandLine) { return @() }
  $out = New-Object System.Collections.ArrayList
  foreach ($m in [regex]::Matches($CommandLine, '"([^"]*)"|(\S+)')) {
    if ($m.Groups[1].Success) { [void]$out.Add($m.Groups[1].Value) } else { [void]$out.Add($m.Groups[2].Value) }
  }
  return @($out)
}

function Test-UvRunsSlackcache {
  # True only for `uv run [flags] --directory <exact repo> [flags] slackcache ...`.
  param([string[]]$Tokens, [string]$RepoNorm)
  $dirIdx = -1
  $dirValue = ''
  for ($i = 0; $i -lt $Tokens.Count; $i++) {
    if ($Tokens[$i] -eq '--directory' -and ($i + 1) -lt $Tokens.Count) { $dirIdx = $i + 1; $dirValue = $Tokens[$i + 1]; break }
    if ($Tokens[$i].StartsWith('--directory=')) { $dirIdx = $i; $dirValue = $Tokens[$i].Substring(12); break }
  }
  if ($dirIdx -lt 0 -or (ConvertTo-NormalizedPath $dirValue) -ne $RepoNorm) { return $false }
  if (-not ($Tokens -contains 'run')) { return $false }
  for ($j = $dirIdx + 1; $j -lt $Tokens.Count; $j++) {
    if ($Tokens[$j].StartsWith('-')) { continue }
    return ($Tokens[$j] -eq 'slackcache' -or $Tokens[$j] -eq 'slackcache.exe')
  }
  return $false
}

function ConvertTo-CimSecond {
  # Win32_Process.CreationDate is second-precision; truncate both sides to that before comparing.
  # Also accept ISO-8601 and Microsoft JSON `/Date(ms)/` strings (ConvertTo-Json round-trips).
  param($Value)
  if ($null -eq $Value -or $Value -eq '') { return $null }
  $dt = $null
  if ($Value -is [datetime]) {
    $dt = [datetime]$Value
  } elseif ($Value -is [string]) {
    $s = [string]$Value
    if ($s -match '^/Date\((-?\d+)([+-]\d{4})?\)/$') {
      $epoch = [datetime]::new(1970, 1, 1, 0, 0, 0, [DateTimeKind]::Utc)
      $dt = $epoch.AddMilliseconds([int64]$Matches[1]).ToLocalTime()
    } else {
      $dt = [datetime]::Parse($s, [System.Globalization.CultureInfo]::InvariantCulture, [System.Globalization.DateTimeStyles]::RoundtripKind)
    }
  } else {
    $dt = [datetime]$Value
  }
  return (Get-Date -Year $dt.Year -Month $dt.Month -Day $dt.Day -Hour $dt.Hour -Minute $dt.Minute -Second $dt.Second -Millisecond 0)
}

function Stop-VerifiedProcess {
  # Kill the exact process instance seen in the snapshot. On Windows PowerShell 5.1, pin the
  # native handle before reading StartTime so a PID cannot be reused before Kill().
  param($Target)
  $proc = $null
  try { $proc = [System.Diagnostics.Process]::GetProcessById([int]$Target.ProcessId) } catch { return 'gone' }
  try {
    $null = $proc.Handle
    if (-not $Target.CreationDate) { return 'changed' }
    $snap = ConvertTo-CimSecond $Target.CreationDate
    $live = ConvertTo-CimSecond $proc.StartTime
    if ($null -eq $snap -or $null -eq $live -or $snap -ne $live) { return 'changed' }
    $proc.Kill()
    return 'stopped'
  } catch {
    if ($proc.HasExited) { return 'gone' }
    throw
  } finally {
    $proc.Dispose()
  }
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

    A process belongs to the product when it launches this checkout's .venv\Scripts\slackcache
    executable directly or through Python, a uv.exe launch of slackcache with --directory <repo>,
    the daemon-silent.vbs wscript launcher, or one of the known scheduled .ps1 scripts in
    ScriptsDir. Everything below such a process (e.g. the hidden powershell the VBS starts, which
    carries only an encoded command) is included.

    `slackcache mcp` trees are owned by the MCP client (Cursor). They are kept unless
    IncludeMcp is set or the tree is truly orphaned (its parent process is gone).
  #>
  param(
    [Parameter(Mandatory = $true)] $Processes,
    [Parameter(Mandatory = $true)][string]$Repo,
    [string[]]$ScriptsDir = @(),
    [int[]]$ProtectedPids = @(),
    [switch]$IncludeMcp
  )

  $Processes = @($Processes | ForEach-Object { $_ })
  $repoNorm = ConvertTo-NormalizedPath $Repo
  $venvScripts = "$repoNorm\.venv\scripts\slackcache"
  $scriptNames = @('sync-pull.ps1', 'evening-snapshot-push.ps1', 'weekly-pull-note.ps1', 'daemon-run.ps1')
  $scriptsNorm = @($ScriptsDir | Where-Object { $_ } | ForEach-Object { ConvertTo-NormalizedPath $_ })
  $vbsPaths = @($scriptsNorm | ForEach-Object { "$_\daemon-silent.vbs" })
  $knownScripts = @($scriptsNorm | ForEach-Object { $d = $_; $scriptNames | ForEach-Object { "$d\$_" } })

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
    $name = if ($p.Name) { ([string]$p.Name).ToLowerInvariant() } else { '' }
    $tokens = @(Split-WindowsCommandLine ([string]$p.CommandLine) | ForEach-Object { ConvertTo-NormalizedPath $_ })
    $hit = $false
    $slackcacheExe = "$venvScripts.exe"
    if ($name -eq 'slackcache.exe' -and $tokens.Count -gt 0 -and $tokens[0] -eq $slackcacheExe) {
      $hit = $true
    } elseif (($name -eq 'python.exe' -or $name -eq 'pythonw.exe') -and
        $tokens.Count -gt 1 -and $tokens[1] -eq $slackcacheExe) {
      $hit = $true
    }
    if (-not $hit -and $name -eq 'wscript.exe') {
      foreach ($v in $vbsPaths) { if ($tokens -contains $v) { $hit = $true; break } }
    }
    if (-not $hit -and $name -eq 'uv.exe' -and (Test-UvRunsSlackcache $tokens $repoNorm)) { $hit = $true }
    if (-not $hit -and $knownScripts.Count -gt 0 -and ($name -eq 'powershell.exe' -or $name -eq 'pwsh.exe')) {
      foreach ($s in $knownScripts) { if ($tokens -contains $s) { $hit = $true; break } }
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
          if ([int]$c.ProcessId -ne [int]$cur.ProcessId -and (Test-ProcessAlive $byPid $c)) { $queue.Enqueue($c) }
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
