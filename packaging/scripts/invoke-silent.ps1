# Shared helper: run a console exe with CREATE_NO_WINDOW (no terminal flash).
# Dot-source from other slackcache scheduled scripts.
function Invoke-SilentProcess {
  param(
    [Parameter(Mandatory = $true)][string]$FilePath,
    [Parameter(Mandatory = $true)][string]$Arguments,
    [string]$WorkingDirectory = '',
    [string]$LogPath = ''
  )

  $psi = New-Object System.Diagnostics.ProcessStartInfo
  $psi.FileName = $FilePath
  $psi.Arguments = $Arguments
  if ($WorkingDirectory) {
    $psi.WorkingDirectory = $WorkingDirectory
  }
  $psi.UseShellExecute = $false
  $psi.CreateNoWindow = $true
  $psi.RedirectStandardOutput = $true
  $psi.RedirectStandardError = $true
  try {
    $psi.StandardOutputEncoding = [System.Text.UTF8Encoding]::new($false)
    $psi.StandardErrorEncoding = [System.Text.UTF8Encoding]::new($false)
  } catch {
    # Older hosts may not allow setting encoding; ignore.
  }

  $proc = New-Object System.Diagnostics.Process
  $proc.StartInfo = $psi
  [void]$proc.Start()
  # Async reads avoid stdout/stderr pipe deadlock.
  $outTask = $proc.StandardOutput.ReadToEndAsync()
  $errTask = $proc.StandardError.ReadToEndAsync()
  $proc.WaitForExit()
  $stdout = $outTask.Result
  $stderr = $errTask.Result
  $combined = @($stdout, $stderr) | Where-Object { $_ -and $_.Trim().Length -gt 0 }
  if ($LogPath -and $combined.Count -gt 0) {
    Add-Content -Path $LogPath -Value ($combined -join [Environment]::NewLine)
  }
  return $proc.ExitCode
}

function Get-SlackcacheUv {
  if ($env:SLACKCACHE_UV -and (Test-Path -LiteralPath $env:SLACKCACHE_UV)) { return $env:SLACKCACHE_UV }
  $cmd = Get-Command uv.exe -ErrorAction SilentlyContinue
  if ($cmd) { return $cmd.Source }
  return (Join-Path $env:USERPROFILE '.local\bin\uv.exe')
}

function Get-SilentUvArgumentLine {
  # Scheduled runs must never rewrite uv.lock or touch .venv: --frozen (no lock update) + --no-sync.
  param(
    [Parameter(Mandatory = $true)][string]$Repo,
    [Parameter(Mandatory = $true)][string[]]$SlackcacheArgs
  )
  $repoArg = if ($Repo -match '[\s"]') { '"' + ($Repo -replace '"', '""') + '"' } else { $Repo }
  return "run --frozen --no-sync --directory $repoArg " + ($SlackcacheArgs -join ' ')
}

function Invoke-SilentUv {
  param(
    [Parameter(Mandatory = $true)][string]$Repo,
    [Parameter(Mandatory = $true)][string[]]$SlackcacheArgs,
    [string]$LogPath = ''
  )
  $argLine = Get-SilentUvArgumentLine -Repo $Repo -SlackcacheArgs $SlackcacheArgs
  return Invoke-SilentProcess -FilePath (Get-SlackcacheUv) -Arguments $argLine -WorkingDirectory $Repo -LogPath $LogPath
}
