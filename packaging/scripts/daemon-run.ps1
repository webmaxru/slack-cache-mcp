# slackcache daemon watchdog run (CREATE_NO_WINDOW - no console flash)
$ErrorActionPreference = 'Continue'
$env:PYTHONUTF8 = '1'
. (Join-Path $PSScriptRoot 'invoke-silent.ps1')
. (Join-Path $PSScriptRoot 'stop-orphans.ps1')
$repo = Resolve-SlackcacheRepo
$log = Join-Path $env:LOCALAPPDATA 'slackcache\logs\daemon.log'
$null = New-Item -ItemType Directory -Force -Path (Split-Path $log) | Out-Null
$code = Invoke-SilentUv -Repo $repo -SlackcacheArgs @('slackcache','daemon','--ensure-single') -LogPath $log
exit $code
