# Friday: pull + status (CREATE_NO_WINDOW - no console flash)
$ErrorActionPreference = 'Continue'
$env:PYTHONUTF8 = '1'
. (Join-Path $PSScriptRoot 'invoke-silent.ps1')
. (Join-Path $PSScriptRoot 'stop-orphans.ps1')
$repo = Resolve-SlackcacheRepo
$log = Join-Path $env:LOCALAPPDATA 'slackcache\logs\weekly-pull.log'
$null = New-Item -ItemType Directory -Force -Path (Split-Path $log) | Out-Null
$stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
Add-Content -Path $log -Value "[$stamp] weekly pull start (pin OneDrive exchange if online-only)"
$code1 = Invoke-SilentUv -Repo $repo -SlackcacheArgs @('slackcache','sync','pull') -LogPath $log
$code2 = Invoke-SilentUv -Repo $repo -SlackcacheArgs @('slackcache','sync','status') -LogPath $log
if ($code1 -ne 0) { exit $code1 }
exit $code2
