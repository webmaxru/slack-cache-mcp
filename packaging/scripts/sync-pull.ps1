# slackcache sync pull at logon/unlock (CREATE_NO_WINDOW - no console flash)
$ErrorActionPreference = 'Continue'
$env:PYTHONUTF8 = '1'
. (Join-Path $PSScriptRoot 'invoke-silent.ps1')
. (Join-Path $PSScriptRoot 'stop-orphans.ps1')
$repo = Resolve-SlackcacheRepo
$log = Join-Path $env:LOCALAPPDATA 'slackcache\logs\sync-pull.log'
$null = New-Item -ItemType Directory -Force -Path (Split-Path $log) | Out-Null
$code = Invoke-SilentUv -Repo $repo -SlackcacheArgs @('slackcache','sync','pull') -LogPath $log
exit $code
