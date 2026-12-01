"""Windows Task Scheduler install/uninstall via schtasks + generated XML."""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape

TASK_NAME = "slackcache-daemon"


def _slackcache_command() -> list[str]:
    """Resolve argv prefix to invoke slackcache (frozen exe or python -m)."""
    if getattr(sys, "frozen", False):
        return [sys.executable]
    # Prefer console script next to the interpreter when available
    exe = shutil.which("slackcache")
    if exe:
        return [exe]
    return [sys.executable, "-m", "slack_cache_mcp.cli"]


def _ps_single_quote(value: str) -> str:
    """Escape a string for inclusion inside a PowerShell single-quoted literal."""
    return value.replace("'", "''")


def generate_task_xml(*, command: list[str] | None = None, data_dir: Path | None = None) -> str:
    """Generate Task Scheduler XML (At log on + 5-minute repetition watchdog).

    Action launches via hidden PowerShell and starts the daemon with
    CreateNoWindow so console-subsystem Python/uv never flash a terminal.
    """
    cmd = command or _slackcache_command()
    exe = cmd[0]
    args = list(cmd[1:]) + ["daemon", "--ensure-single"]
    if data_dir is not None:
        args.extend(["--data-dir", str(data_dir)])
    # Use Windows-aware quoting rules for the child process argument string.
    args_s = subprocess.list2cmdline(args)
    work = str(Path(exe).resolve().parent)

    # PowerShell payload uses only single-quoted path/arg literals so the
    # outer -Command "..." quoting stays stable and --ensure-single remains
    # visible in the task XML for tests/operators.
    ps_command = (
        "$psi=New-Object System.Diagnostics.ProcessStartInfo;"
        f"$psi.FileName='{_ps_single_quote(exe)}';"
        f"$psi.Arguments='{_ps_single_quote(args_s)}';"
        f"$psi.WorkingDirectory='{_ps_single_quote(work)}';"
        "$psi.UseShellExecute=$false;$psi.CreateNoWindow=$true;"
        "$p=[System.Diagnostics.Process]::Start($psi);$p.WaitForExit();exit $p.ExitCode"
    )
    powershell_args = (
        "-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden "
        f'-Command "{ps_command}"'
    )

    return f"""<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.4" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>slack-cache-mcp continuous offline archive daemon (silent / no console)</Description>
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
      <Command>powershell.exe</Command>
      <Arguments>{escape(powershell_args)}</Arguments>
      <WorkingDirectory>{escape(work)}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"""


def install_task(*, data_dir: Path | None = None, command: list[str] | None = None) -> dict[str, Any]:
    if sys.platform != "win32":
        return {"ok": False, "error": "windows_only"}
    xml = generate_task_xml(command=command, data_dir=data_dir)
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
