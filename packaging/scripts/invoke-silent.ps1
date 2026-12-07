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
  # Stream line-by-line so an indefinite daemon cannot retain unbounded stdout/stderr.
  $state = [pscustomobject]@{ Path = $LogPath; Lock = (New-Object object) }
  $streamHandler = {
    if ($null -eq $EventArgs.Data -or -not $EventArgs.Data) { return }
    $s = $Event.MessageData
    if (-not $s.Path) { return }
    [System.Threading.Monitor]::Enter($s.Lock)
    try { Add-Content -LiteralPath $s.Path -Value ([string]$EventArgs.Data) }
    finally { [System.Threading.Monitor]::Exit($s.Lock) }
  }
  $outSub = Register-ObjectEvent -InputObject $proc -EventName OutputDataReceived -Action $streamHandler -MessageData $state
  $errSub = Register-ObjectEvent -InputObject $proc -EventName ErrorDataReceived -Action $streamHandler -MessageData $state

  try {
    if (-not $proc.Start()) {
      if ($LogPath) { Add-Content -LiteralPath $LogPath -Value "failed to start: $FilePath" }
      return 1
    }
  } catch {
    if ($LogPath) { Add-Content -LiteralPath $LogPath -Value "failed to start: $FilePath :: $($_.Exception.Message)" }
    Unregister-Event -SourceIdentifier $outSub.Name -ErrorAction SilentlyContinue
    Unregister-Event -SourceIdentifier $errSub.Name -ErrorAction SilentlyContinue
    Remove-Job $outSub, $errSub -Force -ErrorAction SilentlyContinue
    return 1
  }

  $proc.BeginOutputReadLine()
  $proc.BeginErrorReadLine()
  $proc.WaitForExit()
  $code = $proc.ExitCode
  Unregister-Event -SourceIdentifier $outSub.Name -ErrorAction SilentlyContinue
  Unregister-Event -SourceIdentifier $errSub.Name -ErrorAction SilentlyContinue
  Remove-Job $outSub, $errSub -Force -ErrorAction SilentlyContinue
  return $code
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
  $uv = Get-SlackcacheUv
  if (-not (Test-Path -LiteralPath $uv)) {
    if ($LogPath) { Add-Content -LiteralPath $LogPath -Value "uv not found: $uv" }
    return 1
  }
  $argLine = Get-SilentUvArgumentLine -Repo $Repo -SlackcacheArgs $SlackcacheArgs
  return Invoke-SilentProcess -FilePath $uv -Arguments $argLine -WorkingDirectory $Repo -LogPath $LogPath
}
