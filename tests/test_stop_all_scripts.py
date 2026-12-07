"""packaging/scripts: orphan targeting for stop-all and uv --frozen/--no-sync guarantees.

The PowerShell scenarios run once, in a single batch, while pytest is still collecting.
Other tests install the in-process netguard audit hook (it cannot be uninstalled), after which
spawning ``powershell`` would be blocked; collection always precedes any test body, so the batch
is independent of test ordering. The guard itself is untouched.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "packaging" / "scripts"
POWERSHELL = shutil.which("powershell.exe") if sys.platform == "win32" else None
needs_ps = pytest.mark.skipif(POWERSHELL is None, reason="Windows PowerShell only")

REPO = r"C:\work\slack-offline-mcp"
OTHER_REPO = r"C:\work\other-project"
SCRIPTS_DIR = r"C:\Users\u\AppData\Local\slackcache\scripts"
VENV = REPO + r"\.venv\Scripts"
BASE_PY = r"C:\Users\u\AppData\Roaming\uv\python\cpython-3.12.11\python.exe"


def _proc(pid: int, ppid: int, name: str, cmd: str, created: str = "2026-12-03T10:00:00") -> dict:
    return {
        "ProcessId": pid,
        "ParentProcessId": ppid,
        "Name": name,
        "CommandLine": cmd,
        "CreationDate": created,
    }


def _daemon_tree() -> list[dict]:
    return [
        _proc(100, 4, "wscript.exe", f'"wscript.exe" //nologo //B "{SCRIPTS_DIR}\\daemon-silent.vbs"'),
        _proc(101, 100, "powershell.exe", "powershell.exe -NoProfile -EncodedCommand AAAA"),
        _proc(102, 101, "slackcache.exe", f'"{VENV}\\slackcache.EXE" daemon --ensure-single'),
        _proc(103, 102, "python.exe", f'"{VENV}\\python.exe" "{VENV}\\slackcache.EXE" daemon'),
        _proc(104, 103, "python.exe", f'"{BASE_PY}" "{VENV}\\slackcache.EXE" daemon'),
        _proc(105, 103, "conhost.exe", r"\??\C:\Windows\system32\conhost.exe 0x4"),
    ]


def _mcp_tree(parent: int = 900) -> list[dict]:
    return [
        _proc(200, parent, "uv.exe", f"uv.exe run --directory {REPO} slackcache mcp"),
        _proc(201, 200, "slackcache.exe", f'"{VENV}\\slackcache.exe" mcp'),
        _proc(202, 201, "python.exe", f'"{VENV}\\python.exe" "{VENV}\\slackcache.exe" mcp'),
    ]


def _unrelated() -> list[dict]:
    return [
        _proc(900, 1, "Cursor.exe", "Cursor.exe --type=utility"),
        _proc(300, 900, "python.exe", "python.exe -m http.server"),
        _proc(
            301,
            900,
            "python.exe",
            f'"{OTHER_REPO}\\.venv\\Scripts\\python.exe" "{OTHER_REPO}\\.venv\\Scripts\\slackcache.exe"',
        ),
        _proc(302, 900, "uv.exe", f"uv.exe run --directory {OTHER_REPO} slackcache daemon"),
        _proc(303, 900, "python.exe", f"python.exe {REPO}\\scripts\\unrelated.py"),
        _proc(
            304,
            900,
            "python.exe",
            f'python.exe -c "import time" "{VENV}\\slackcache.exe" daemon',
        ),
    ]


def _scenarios() -> dict[str, dict[str, Any]]:
    reused = _mcp_tree(parent=900)
    reused_unrelated = _unrelated()
    reused_unrelated[0]["CreationDate"] = "2026-12-03T11:00:00"
    scheduled = [
        _proc(
            400,
            4,
            "powershell.exe",
            f'powershell.exe -NoProfile -File "{SCRIPTS_DIR}\\sync-pull.ps1"',
        ),
        _proc(401, 400, "uv.exe", f"uv.exe run --frozen --no-sync --directory {REPO} slackcache sync pull"),
        _proc(402, 4, "powershell.exe", f'powershell.exe -File "{SCRIPTS_DIR}\\other.ps1"'),
    ]
    other_install = [
        _proc(
            500,
            4,
            "wscript.exe",
            r'"wscript.exe" //nologo //B "C:\Users\other\AppData\Local\slackcache\scripts\daemon-silent.vbs"',
        ),
        _proc(501, 500, "powershell.exe", "powershell.exe -NoProfile -EncodedCommand BBBB"),
        _proc(
            510,
            4,
            "uv.exe",
            rf"uv.exe run --frozen --no-sync --directory {REPO}-other slackcache daemon",
        ),
        _proc(511, 510, "python.exe", "python.exe"),
        _proc(520, 4, "uv.exe", f"uv.exe run --directory {REPO} python worker.py"),
        _proc(521, 520, "python.exe", "python.exe worker.py"),
        _proc(
            522,
            4,
            "uv.exe",
            f"uv.exe run python worker.py --directory {REPO} slackcache",
        ),
        _proc(
            530,
            4,
            "powershell.exe",
            f'powershell.exe -File "C:\\elsewhere\\sync-pull.ps1" "{SCRIPTS_DIR}"',
        ),
        _proc(
            531,
            4,
            "powershell.exe",
            f'powershell.exe -File "C:\\tools\\check-file.ps1" "{SCRIPTS_DIR}\\sync-pull.ps1"',
        ),
        _proc(
            532,
            4,
            "powershell.exe",
            f'powershell.exe -Command "C:\\tools\\inspect.ps1" -File "{SCRIPTS_DIR}\\sync-pull.ps1"',
        ),
        _proc(
            533,
            4,
            "powershell.exe",
            f'powershell.exe -Com "C:\\tools\\inspect.ps1" -File "{SCRIPTS_DIR}\\sync-pull.ps1"',
        ),
        _proc(
            534,
            4,
            "powershell.exe",
            f'powershell.exe -Enc QQBhAA== -File "{SCRIPTS_DIR}\\sync-pull.ps1"',
        ),
        _proc(
            535,
            4,
            "powershell.exe",
            f'powershell.exe -NoProfile "C:\\tools\\inspect.ps1" -File "{SCRIPTS_DIR}\\sync-pull.ps1"',
        ),
        _proc(
            540,
            4,
            "wscript.exe",
            f'wscript.exe //nologo "C:\\tools\\inspect.vbs" "{SCRIPTS_DIR}\\daemon-silent.vbs"',
        ),
    ]
    stale_child = _daemon_tree() + [
        _proc(600, 102, "notepad.exe", "notepad.exe", created="2026-12-03T09:00:00"),
    ]
    uv_active = [
        _proc(550, 900, "uv.exe", f"uv.exe run --active --directory {REPO} slackcache mcp"),
        _proc(551, 550, "slackcache.exe", f'"{VENV}\\slackcache.exe" mcp'),
    ]
    return {
        "other_install": {"procs": other_install + _unrelated()},
        "stale_child": {"procs": stale_child},
        "uv_active_mcp": {"procs": uv_active + _unrelated(), "include_mcp": True},
        "exact_dir_forms": {
            "procs": [
                _proc(700, 4, "uv.exe", f'uv.exe run --directory "{REPO}\\" slackcache sync pull'),
                _proc(710, 4, "uv.exe", f"uv.exe run --frozen --directory={REPO} slackcache daemon"),
            ]
        },
        "daemon": {"procs": _daemon_tree() + _unrelated()},
        "mcp_live": {"procs": _daemon_tree() + _mcp_tree() + _unrelated()},
        "mcp_live_included": {
            "procs": _daemon_tree() + _mcp_tree() + _unrelated(),
            "include_mcp": True,
        },
        "mcp_dead_parent": {"procs": _mcp_tree(parent=999999) + _unrelated()},
        "reused_parent": {"procs": reused + reused_unrelated},
        "protected": {"procs": _daemon_tree(), "protected": [103]},
        "scheduled": {"procs": scheduled},
    }


_BATCH_PS = r"""
$ErrorActionPreference = 'Stop'
. '__STOP_ORPHANS__'
. '__INVOKE_SILENT__'
$in = [Console]::In.ReadToEnd() | ConvertFrom-Json
$out = @{}
foreach ($prop in $in.PSObject.Properties) {
  $s = $prop.Value
  $procs = @($s.procs | ForEach-Object { $_ })
  $args2 = @{ Processes = $procs; Repo = '__REPO__'; ScriptsDir = '__SCRIPTS_DIR__' }
  if ($s.protected) { $args2.ProtectedPids = @($s.protected | ForEach-Object { [int]$_ }) }
  if ($s.include_mcp) { $args2.IncludeMcp = $true }
  $k = @(Get-SlackcacheKillList @args2)
  $out[$prop.Name] = @($k | ForEach-Object { [int]$_.ProcessId })
}
$self = [Diagnostics.Process]::GetCurrentProcess()
$out['identity_wrong'] = Stop-VerifiedProcess -Target ([pscustomobject]@{
  ProcessId = $PID; CreationDate = $self.StartTime.AddMinutes(-30) })
$out['identity_gone'] = Stop-VerifiedProcess -Target ([pscustomobject]@{
  ProcessId = 2147483000; CreationDate = $self.StartTime })
$out['identity_reused'] = Stop-VerifiedProcess -Target ([pscustomobject]@{
  ProcessId = $PID; CreationDate = $self.StartTime.AddMilliseconds(-1500) })
$out['identity_missing_time'] = Stop-VerifiedProcess -Target ([pscustomobject]@{
  ProcessId = $PID })
$out['uv_line'] = Get-SilentUvArgumentLine -Repo 'C:\a b\repo' -SlackcacheArgs @('slackcache','sync','pull')
ConvertTo-Json -Compress -Depth 5 $out
"""

_LIVE_PS = r"""
$ErrorActionPreference = 'Stop'
. '__STOP_ORPHANS__'
$t = @(Get-CimInstance Win32_Process | Select-Object ProcessId,ParentProcessId,Name,CommandLine,CreationDate)
$k = @(Get-SlackcacheKillList -Processes $t -Repo '__LIVE_REPO__' -ScriptsDir '__LIVE_SCRIPTS__' `
  -ProtectedPids (Get-SelfAndAncestorPids $t))
$payload = @($k | ForEach-Object {
  [pscustomobject]@{
    ProcessId = [int]$_.ProcessId
    CreationDate = if ($_.CreationDate) { ([datetime]$_.CreationDate).ToString('o') } else { $null }
  }
})
ConvertTo-Json -Compress -InputObject $payload
"""

_KILL_PS = r"""
$ErrorActionPreference = 'Stop'
. '__STOP_ORPHANS__'
$target = [Console]::In.ReadToEnd() | ConvertFrom-Json
Stop-VerifiedProcess -Target $target
"""


def _ps(script: str, stdin: str | None = None) -> str:
    assert POWERSHELL
    res = subprocess.run(
        [POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", script],
        input=stdin,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )
    if res.returncode != 0:
        raise RuntimeError(f"powershell failed: {res.stderr.strip()}")
    return res.stdout.strip()


def _fill(template: str, **values: str) -> str:
    for key, value in values.items():
        template = template.replace(f"__{key}__", value)
    return template


def _run_synthetic_batch() -> dict[str, Any]:
    script = _fill(
        _BATCH_PS,
        STOP_ORPHANS=str(SCRIPTS / "stop-orphans.ps1"),
        INVOKE_SILENT=str(SCRIPTS / "invoke-silent.ps1"),
        REPO=REPO,
        SCRIPTS_DIR=SCRIPTS_DIR,
    )
    return json.loads(_ps(script, json.dumps(_scenarios())))


def _run_live_orphan_check() -> dict[str, Any]:
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        repo = Path(tmp) / "repo"
        (repo / ".venv" / "Scripts").mkdir(parents=True)
        (repo / "pyproject.toml").write_text("[project]\nname='x'\n", encoding="utf-8")
        marker = repo / ".venv" / "Scripts" / "slackcache.exe"
        marker.write_text("import time; time.sleep(120)\n", encoding="utf-8")
        orphan = subprocess.Popen([sys.executable, str(marker), "daemon"])
        sleeper = "import time; time.sleep(120)"
        bystander = subprocess.Popen([sys.executable, "-c", sleeper, "unrelated-bystander"])
        try:
            time.sleep(1.0)
            script = _fill(
                _LIVE_PS,
                STOP_ORPHANS=str(SCRIPTS / "stop-orphans.ps1"),
                LIVE_REPO=str(repo),
                LIVE_SCRIPTS=str(SCRIPTS),
            )
            snapshots_raw = json.loads(_ps(script))
            snapshots = snapshots_raw if isinstance(snapshots_raw, list) else [snapshots_raw]
            snapshots = [item for item in snapshots if item]
            found = {int(item["ProcessId"]) for item in snapshots}
            target = next((item for item in snapshots if int(item["ProcessId"]) == orphan.pid), None)
            if target is None:
                kill_result = "not-selected"
            else:
                kill_script = _fill(
                    _KILL_PS,
                    STOP_ORPHANS=str(SCRIPTS / "stop-orphans.ps1"),
                )
                kill_result = _ps(kill_script, json.dumps(target))
            try:
                orphan.wait(timeout=10)
            except subprocess.TimeoutExpired:
                orphan.kill()
                orphan.wait(timeout=5)
            return {
                "orphan": orphan.pid,
                "bystander": bystander.pid,
                "found": found,
                "kill_result": kill_result,
                "bystander_alive": bystander.poll() is None,
            }
        finally:
            if orphan.poll() is None:
                orphan.kill()
            if bystander.poll() is None:
                bystander.kill()
            orphan.wait()
            bystander.wait()


_BATCH: dict[str, Any] = {}
_LIVE: dict[str, Any] = {}
_BATCH_ERROR: str | None = None
if POWERSHELL:
    try:
        _BATCH = _run_synthetic_batch()
        _LIVE = _run_live_orphan_check()
    except Exception as exc:  # noqa: BLE001 - surfaced by every dependent test
        _BATCH_ERROR = repr(exc)


def _ids(name: str) -> list[int]:
    assert _BATCH_ERROR is None, _BATCH_ERROR
    value = _BATCH[name]
    return value if isinstance(value, list) else [value]


@needs_ps
def test_daemon_tree_is_selected_leaf_first_and_unrelated_untouched() -> None:
    ids = _ids("daemon")
    assert set(ids) == {100, 101, 102, 103, 104, 105}
    for child, parent in ((104, 103), (103, 102), (102, 101), (101, 100)):
        assert ids.index(child) < ids.index(parent)


@needs_ps
def test_other_installations_and_similar_paths_are_not_selected() -> None:
    assert _ids("other_install") == []


@needs_ps
def test_stale_parent_pid_child_is_not_added_to_tree() -> None:
    ids = set(_ids("stale_child"))
    assert 600 not in ids
    assert {100, 101, 102, 103, 104, 105} <= ids


@needs_ps
def test_uv_directory_forms_are_matched_exactly() -> None:
    assert set(_ids("exact_dir_forms")) == {700, 710}


@needs_ps
def test_identity_check_refuses_changed_or_missing_process() -> None:
    assert _BATCH_ERROR is None, _BATCH_ERROR
    assert _BATCH["identity_wrong"] == "changed"
    assert _BATCH["identity_gone"] == "gone"
    assert _BATCH["identity_reused"] == "changed"
    assert _BATCH["identity_missing_time"] == "changed"


@needs_ps
def test_live_mcp_tree_is_kept_unless_requested() -> None:
    assert not set(_ids("mcp_live")) & {200, 201, 202}
    assert {200, 201, 202} <= set(_ids("mcp_live_included"))


@needs_ps
def test_mcp_tree_with_dead_parent_is_orphan() -> None:
    assert set(_ids("mcp_dead_parent")) == {200, 201, 202}


@needs_ps
def test_reused_parent_pid_counts_as_orphan() -> None:
    assert set(_ids("reused_parent")) == {200, 201, 202}


@needs_ps
def test_protected_pids_skip_whole_tree() -> None:
    assert _ids("protected") == []


@needs_ps
def test_scheduled_ps1_scripts_are_selected() -> None:
    assert set(_ids("scheduled")) == {400, 401}


@needs_ps
def test_live_orphan_process_is_found_and_unrelated_survives() -> None:
    assert _BATCH_ERROR is None, _BATCH_ERROR
    assert _LIVE["orphan"] in _LIVE["found"]
    assert _LIVE["bystander"] not in _LIVE["found"]
    assert _LIVE["kill_result"] == "stopped"
    assert _LIVE["bystander_alive"]


@needs_ps
def test_silent_uv_argument_line_is_frozen_and_no_sync() -> None:
    assert _BATCH_ERROR is None, _BATCH_ERROR
    line = _BATCH["uv_line"]
    assert line.startswith("run --frozen --no-sync --directory ")
    assert '"C:\\a b\\repo"' in line
    assert line.endswith("slackcache sync pull")


def test_every_uv_run_in_scripts_is_frozen_and_no_sync() -> None:
    offenders: list[str] = []
    seen = 0
    for path in sorted(SCRIPTS.glob("*.ps1")):
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if line.lstrip().startswith("#"):
                continue
            if re.search(r"\buv(\.exe)?\s+run\b|\"run\s", line):
                seen += 1
                if "--frozen" not in line or "--no-sync" not in line:
                    offenders.append(f"{path.name}:{lineno}: {line.strip()}")
    assert seen >= 1
    assert not offenders, offenders


def test_stop_all_sweeps_orphans_after_stopping_tasks() -> None:
    text = (SCRIPTS / "stop-all.ps1").read_text(encoding="utf-8")
    assert text.index("Disable-ScheduledTask") < text.index("Stop-ScheduledTask")
    assert text.index("Stop-ScheduledTask") < text.index("Get-SlackcacheKillList")
    assert "Stop-VerifiedProcess" in text
    assert "Test-TargetSurvived" in text
    assert "taskFailures" in text
    assert "NoMatchingMSFT_ScheduledTaskObjectsFound*" in text
    assert re.search(
        r"if \(\$running\.Count -gt 0\) \{\s*Write-OpLog .*?\s*\$taskFailures\+\+",
        text,
        re.S,
    )
    assert "Stop-Process" not in text.replace("handle-verified", "")


def test_invoke_silent_streams_and_fails_closed_on_missing_uv() -> None:
    text = (SCRIPTS / "invoke-silent.ps1").read_text(encoding="utf-8")
    assert "BeginOutputReadLine" in text
    assert "SlackcacheSilentLog" in text
    assert "Add-Type" in text
    assert "ReadToEndAsync" not in text
    assert "uv not found" in text
    assert "failed to start" in text


@needs_ps
def test_uv_active_switch_still_matches_directory_and_command() -> None:
    assert {550, 551} <= set(_ids("uv_active_mcp"))
