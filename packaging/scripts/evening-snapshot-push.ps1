# ~18:00: snapshot then push (CREATE_NO_WINDOW - no console flash)
$ErrorActionPreference = 'Continue'
$env:PYTHONUTF8 = '1'
. (Join-Path $PSScriptRoot 'invoke-silent.ps1')
. (Join-Path $PSScriptRoot 'stop-orphans.ps1')
$repo = Resolve-SlackcacheRepo
$log = Join-Path $env:LOCALAPPDATA 'slackcache\logs\evening-sync.log'
$null = New-Item -ItemType Directory -Force -Path (Split-Path $log) | Out-Null
$code1 = Invoke-SilentUv -Repo $repo -SlackcacheArgs @('slackcache','snapshot','--once') -LogPath $log
$code2 = Invoke-SilentUv -Repo $repo -SlackcacheArgs @('slackcache','sync','push') -LogPath $log
if ($code1 -ne 0) { exit $code1 }
exit $code2
