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
  $p = $Path.Trim().Trim('"')
  # Preserve wscript host switches (//nologo); do not turn them into \\nologo.
  if ($p.StartsWith('//')) { return $p.ToLowerInvariant() }
  return $p.Replace('/', '\').TrimEnd('\').ToLowerInvariant()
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
  # True only when uv's own options include --directory <exact repo> and the executed command is slackcache.
  # Application arguments after the command are ignored (so `uv run python x.py --directory <repo> slackcache` is not a hit).
  param([string[]]$Tokens, [string]$RepoNorm)
  $runIdx = -1
  for ($i = 0; $i -lt $Tokens.Count; $i++) {
    if ($Tokens[$i] -eq 'run') { $runIdx = $i; break }
  }
  if ($runIdx -lt 0) { return $false }

  # uv run options that consume a following value (see `uv run --help`).
  $takesValue = @(
    '--directory', '--project', '--python', '-p', '--with', '--with-editable', '--with-requirements',
    '--package', '--index', '--default-index', '--index-url', '--extra-index-url', '--find-links',
    '--config-file', '--cache-dir', '--color', '--exclude-newer', '--keyring-provider', '--link-mode',
    '--python-preference', '--python-fetch', '--refresh-package', '--reinstall-package'
  )

  $dirValue = $null
  $cmd = $null
  $i = $runIdx + 1
  while ($i -lt $Tokens.Count) {
    $t = $Tokens[$i]
    if ($t -eq '--') { if (($i + 1) -lt $Tokens.Count) { $cmd = $Tokens[$i + 1] }; break }
    if ($t.StartsWith('--directory=')) { $dirValue = $t.Substring(12); $i++; continue }
    if ($t -eq '--directory' -and ($i + 1) -lt $Tokens.Count) { $dirValue = $Tokens[$i + 1]; $i += 2; continue }
    if ($t.StartsWith('-') -and $t.Length -gt 1) {
      $base = ($t.Split('='))[0]
      if (($takesValue -contains $base) -and ($t -notmatch '=')) { $i += 2 } else { $i++ }
      continue
    }
    $cmd = $t
    break
  }
  if ((ConvertTo-NormalizedPath $dirValue) -ne $RepoNorm) { return $false }
  return ($cmd -eq 'slackcache' -or $cmd -eq 'slackcache.exe')
}

function Get-WscriptScriptOperand {
  # After wscript host options (//...), the next token is the script being executed.
  param([string[]]$Tokens)
  for ($i = 1; $i -lt $Tokens.Count; $i++) {
    if ($Tokens[$i].StartsWith('//')) { continue }
    return $Tokens[$i]
  }
  return $null
}

function Test-PowerShellCommandModeToken {
  # True for -Command/-EncodedCommand when the token is a valid prefix of that switch
  # (PowerShell accepts -c/-com/-command and -e/-enc/-encodedcommand). Reject tokens that are
  # longer than the full switch name so -config / -executionpolicy are not treated as command mode.
  param([string]$Token)
  if (-not $Token.StartsWith('-') -or $Token -eq '-' -or $Token -eq '--') { return $false }
  $t = $Token.TrimStart('-').ToLowerInvariant()
  if ('encodedcommand'.StartsWith($t) -and $t.Length -ge 1) { return $true }
  if ('command'.StartsWith($t) -and $t.Length -ge 1) { return $true }
  return $false
}

function Test-PowerShellValueHostOption {
  # Host switches that consume the next argv token (excluding -File/-Command, handled separately).
  param([string]$Token)
  if (-not $Token.StartsWith('-') -or $Token -eq '-' -or $Token -eq '--') { return $false }
  $t = $Token.TrimStart('-').ToLowerInvariant()
  foreach ($opt in @(
      'executionpolicy', 'windowstyle', 'inputformat', 'outputformat',
      'psconsolefile', 'version', 'workingdirectory', 'configurationname'
    )) {
    if ($opt.StartsWith($t) -and $t.Length -ge 1) { return $true }
  }
  return $false
}

function Get-PowerShellFileTarget {
  # The script PowerShell is executing via -File/-f. Stop at -Command/-EncodedCommand, and also at
  # the first positional token (implicit script/command), so a later -File belonging to that
  # script is not treated as the host target.
  param([string[]]$Tokens)
  $i = 0
  if ($Tokens.Count -gt 0 -and ($Tokens[0] -match '(^|\\)(powershell|pwsh)(\.exe)?$')) { $i = 1 }
  while ($i -lt $Tokens.Count) {
    $t = $Tokens[$i]
    if (Test-PowerShellCommandModeToken $t) { return $null }
    if (($t -eq '-file' -or $t -eq '-f') -and ($i + 1) -lt $Tokens.Count) {
      return $Tokens[$i + 1]
    }
    if ($t.StartsWith('-') -and $t.Length -gt 1) {
      if ((Test-PowerShellValueHostOption $t) -and (($i + 1) -lt $Tokens.Count)) { $i += 2; continue }
      $i++; continue
    }
    # First positional argument ends host-switch parsing.
    return $null
  }
  return $null
}

function ConvertTo-ComparableTime {
  # Preserve full DateTime precision (including fractional seconds from CIM).
  # Accept DateTime, ISO-8601, and Microsoft JSON `/Date(ms)/` strings.
  param($Value)
  if ($null -eq $Value -or $Value -eq '') { return $null }
  if ($Value -is [datetime]) { return [datetime]$Value }
  if ($Value -is [string]) {
    $s = [string]$Value
    if ($s -match '^/Date\((-?\d+)([+-]\d{4})?\)/$') {
      $epoch = [datetime]::new(1970, 1, 1, 0, 0, 0, [DateTimeKind]::Utc)
      return $epoch.AddMilliseconds([int64]$Matches[1]).ToLocalTime()
    }
    return [datetime]::Parse($s, [System.Globalization.CultureInfo]::InvariantCulture, [System.Globalization.DateTimeStyles]::RoundtripKind)
  }
  return [datetime]$Value
}

function Stop-VerifiedProcess {
  # Kill the exact process instance seen in the snapshot. Pin the native handle, then re-query
  # Win32_Process.CreationDate for the same PID and require an exact match with the snapshot
  # (same CIM property / precision - not Process.StartTime).
  param($Target)
  $proc = $null
  try { $proc = [System.Diagnostics.Process]::GetProcessById([int]$Target.ProcessId) } catch { return 'gone' }
  try {
    $null = $proc.Handle
    if (-not $Target.CreationDate) { return 'changed' }
    $fresh = Get-CimInstance Win32_Process -Filter ("ProcessId={0}" -f [int]$Target.ProcessId) -ErrorAction SilentlyContinue
    if ($null -eq $fresh) { return 'gone' }
    $snap = ConvertTo-ComparableTime $Target.CreationDate
    $live = ConvertTo-ComparableTime $fresh.CreationDate
    if ($null -eq $snap -or $null -eq $live -or $snap.Ticks -ne $live.Ticks) { return 'changed' }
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
      $operand = Get-WscriptScriptOperand $tokens
      if ($operand -and ($vbsPaths -contains $operand)) { $hit = $true }
    }
    if (-not $hit -and $name -eq 'uv.exe' -and (Test-UvRunsSlackcache $tokens $repoNorm)) { $hit = $true }
    if (-not $hit -and $knownScripts.Count -gt 0 -and ($name -eq 'powershell.exe' -or $name -eq 'pwsh.exe')) {
      $fileTarget = Get-PowerShellFileTarget $tokens
      if ($fileTarget -and ($knownScripts -contains $fileTarget)) { $hit = $true }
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
