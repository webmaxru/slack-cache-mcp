"""Windows Task Scheduler install/uninstall via schtasks + generated XML."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape

TASK_NAME = "slackcache-daemon"
LAUNCHER_NAME = "daemon-silent.vbs"


def _slackcache_command() -> list[str]:
    """Resolve argv prefix to invoke slackcache (frozen exe or python -m)."""
    if getattr(sys, "frozen", False):
        return [sys.executable]
    # Prefer console script next to the interpreter when available
    exe = shutil.which("slackcache")
    if exe:
        return [exe]
    return [sys.executable, "-m", "slack_cache_mcp.cli"]


def default_scripts_dir() -> Path:
    """Stable per-user scripts dir for the silent daemon launcher."""
    local = os.environ.get("LOCALAPPDATA")
    if local:
        return Path(local) / "slackcache" / "scripts"
    return Path.home() / "AppData" / "Local" / "slackcache" / "scripts"


def _vbs_embed(value: str) -> str:
    """Escape a string for inclusion inside a VBS double-quoted literal."""
    return value.replace('"', '""')


def _vbs_quoted_argv_expr(argv: list[str]) -> str:
    """Build a VBS expression that concatenates Chr(34)-quoted argv elements.

    Each argument is always quoted so paths with spaces or apostrophes round-trip
    through ``WScript.Shell.Run`` without depending on nested PowerShell quoting.
    """
    parts: list[str] = []
    for i, arg in enumerate(argv):
        piece = f'Chr(34) & "{_vbs_embed(arg)}" & Chr(34)'
        if i == 0:
            parts.append(piece)
        else:
            parts.append(f'" " & {piece}')
    return " & ".join(parts)


def generate_vbs_launcher(*, argv: list[str], work: str) -> str:
    """Generate a wscript GUI-host launcher that runs argv with no console window.

    ``wscript.exe`` is a GUI-subsystem binary (no console allocation). ``Run`` with
    window style ``0`` keeps the child hidden; launch failures exit nonzero so
    Task Scheduler ``RestartOnFailure`` can apply.
    """
    if not argv:
        raise ValueError("argv must be non-empty")
    cmd_expr = _vbs_quoted_argv_expr(argv)
    work_lit = _vbs_embed(work)
    return (
        "Option Explicit\r\n"
        "Dim sh, rc, cmd\r\n"
        "On Error Resume Next\r\n"
        'Set sh = CreateObject("WScript.Shell")\r\n'
        "If Err.Number <> 0 Then WScript.Quit 1\r\n"
        f'sh.CurrentDirectory = "{work_lit}"\r\n'
        "If Err.Number <> 0 Then WScript.Quit 1\r\n"
        f"cmd = {cmd_expr}\r\n"
        "If Err.Number <> 0 Then WScript.Quit 1\r\n"
        "' Window style 0 = hidden; WaitOnReturn True\r\n"
        "rc = sh.Run(cmd, 0, True)\r\n"
        "If Err.Number <> 0 Then WScript.Quit 1\r\n"
        "WScript.Quit rc\r\n"
    )


def _daemon_argv(command: list[str] | None, data_dir: Path | None) -> tuple[list[str], str]:
    cmd = list(command or _slackcache_command())
    exe = cmd[0]
    argv = cmd + ["daemon", "--ensure-single"]
    if data_dir is not None:
        argv.extend(["--data-dir", str(data_dir)])
    work = str(Path(exe).resolve().parent)
    return argv, work


def generate_task_xml(
    *,
    command: list[str] | None = None,
    data_dir: Path | None = None,
    launcher_path: Path | None = None,
) -> str:
    """Generate Task Scheduler XML (At log on + 5-minute repetition watchdog).

    Action runs ``wscript.exe`` (GUI subsystem) against a VBS launcher so neither
    the host nor the console-subsystem daemon child flashes a terminal. The VBS
    content is written by ``install_task`` (see ``generate_vbs_launcher``).
    """
    argv, work = _daemon_argv(command, data_dir)
    launcher = Path(launcher_path) if launcher_path is not None else default_scripts_dir() / LAUNCHER_NAME
    # list2cmdline quotes the launcher path when it contains spaces.
    wscript_args = subprocess.list2cmdline(["//nologo", "//B", str(launcher)])
    # Keep the real daemon argv visible for operators/tests (not only inside VBS).
    argv_s = subprocess.list2cmdline(argv)
    description = (
        "slack-cache-mcp continuous offline archive daemon (silent / no console); "
        f"runs: {argv_s}"
    )

    return f"""<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.4" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>{escape(description)}</Description>
    <URI>\\{TASK_NAME}</URI>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
      <Repetition>
        <Interval>PT5M</Interval>
        <StopAtDurationEnd>false</StopAtDurationEnd>
      </Repetition>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <IdleSettings>
      <StopOnIdleEnd>false</StopOnIdleEnd>
      <RestartOnIdle>false</RestartOnIdle>
    </IdleSettings>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>true</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <WakeToRun>false</WakeToRun>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Priority>7</Priority>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>3</Count>
    </RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>wscript.exe</Command>
      <Arguments>{escape(wscript_args)}</Arguments>
      <WorkingDirectory>{escape(str(launcher.parent))}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"""


def install_task(*, data_dir: Path | None = None, command: list[str] | None = None) -> dict[str, Any]:
    if sys.platform != "win32":
        return {"ok": False, "error": "windows_only"}
    argv, work = _daemon_argv(command, data_dir)
    scripts_dir = default_scripts_dir()
    scripts_dir.mkdir(parents=True, exist_ok=True)
    launcher_path = scripts_dir / LAUNCHER_NAME
    launcher_path.write_text(generate_vbs_launcher(argv=argv, work=work), encoding="utf-8")
    xml = generate_task_xml(command=command, data_dir=data_dir, launcher_path=launcher_path)
    with tempfile.NamedTemporaryFile(
        "w", suffix=".xml", delete=False, encoding="utf-16"
    ) as fh:
        fh.write(xml)
        xml_path = Path(fh.name)
    try:
        proc = subprocess.run(
            ["schtasks", "/Create", "/TN", TASK_NAME, "/XML", str(xml_path), "/F"],
            check=False,
            capture_output=True,
            text=True,
        )
        return {
            "ok": proc.returncode == 0,
            "returncode": proc.returncode,
            "stdout": (proc.stdout or "").strip(),
            "stderr": (proc.stderr or "").strip(),
            "task": TASK_NAME,
            "launcher": str(launcher_path),
        }
    finally:
        xml_path.unlink(missing_ok=True)


def uninstall_task() -> dict[str, Any]:
    if sys.platform != "win32":
        return {"ok": False, "error": "windows_only"}
    proc = subprocess.run(
        ["schtasks", "/Delete", "/TN", TASK_NAME, "/F"],
        check=False,
        capture_output=True,
        text=True,
    )
    return {
        "ok": proc.returncode == 0,
        "returncode": proc.returncode,
        "stdout": (proc.stdout or "").strip(),
        "stderr": (proc.stderr or "").strip(),
        "task": TASK_NAME,
    }


def task_status() -> dict[str, Any]:
    if sys.platform != "win32":
        return {"ok": False, "error": "windows_only", "installed": False}
    proc = subprocess.run(
        ["schtasks", "/Query", "/TN", TASK_NAME, "/FO", "LIST", "/V"],
        check=False,
        capture_output=True,
        text=True,
    )
    return {
        "ok": proc.returncode == 0,
        "installed": proc.returncode == 0,
        "returncode": proc.returncode,
        "stdout": (proc.stdout or "").strip(),
        "stderr": (proc.stderr or "").strip(),
        "task": TASK_NAME,
    }
