# Shared helper: run a console exe with CREATE_NO_WINDOW (no terminal flash).
# Dot-source from other slackcache scheduled scripts.

if (-not ('SlackcacheSilentLog' -as [type])) {
  Add-Type -TypeDefinition @'
using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
public sealed class SlackcacheSilentLog {
  private readonly string _path;
  private readonly object _gate = new object();
  public SlackcacheSilentLog(string path) { _path = path ?? ""; }
  public void OnData(object sender, DataReceivedEventArgs e) {
    if (e == null || e.Data == null || _path.Length == 0) return;
    lock (_gate) {
      File.AppendAllText(_path, e.Data + Environment.NewLine);
    }
  }
}
'@
}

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
  # Compiled .NET callback (has no PowerShell runspace dependency) so WaitForExit can block
  # the host while a long-lived daemon still streams to the log without unbounded buffers.
  $logger = New-Object SlackcacheSilentLog ($LogPath)
  $handler = [System.Delegate]::CreateDelegate(
    [System.Diagnostics.DataReceivedEventHandler],
    $logger,
    [SlackcacheSilentLog].GetMethod('OnData')
  )
  $proc.add_OutputDataReceived($handler)
  $proc.add_ErrorDataReceived($handler)

  try {
    if (-not $proc.Start()) {
      if ($LogPath) { Add-Content -LiteralPath $LogPath -Value "failed to start: $FilePath" }
      return 1
    }
  } catch {
    if ($LogPath) { Add-Content -LiteralPath $LogPath -Value "failed to start: $FilePath :: $($_.Exception.Message)" }
    return 1
  }

  $proc.BeginOutputReadLine()
  $proc.BeginErrorReadLine()
  $proc.WaitForExit()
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
  $uv = Get-SlackcacheUv
  if (-not (Test-Path -LiteralPath $uv)) {
    if ($LogPath) { Add-Content -LiteralPath $LogPath -Value "uv not found: $uv" }
    return 1
  }
  $argLine = Get-SilentUvArgumentLine -Repo $Repo -SlackcacheArgs $SlackcacheArgs
  return Invoke-SilentProcess -FilePath $uv -Arguments $argLine -WorkingDirectory $Repo -LogPath $LogPath
}
