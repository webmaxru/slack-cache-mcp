"""Backup API + short daemon cycle + task XML + encryption spike."""

from __future__ import annotations

import shutil
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from slack_cache_mcp.backup import backup_archive
from slack_cache_mcp.config import load_settings
from slack_cache_mcp.crypto_spike import run_encryption_spike
from slack_cache_mcp.daemon import run_daemon
from slack_cache_mcp.pipeline import run_snapshot_once
from slack_cache_mcp.task_windows import (
    generate_task_xml,
    generate_vbs_launcher,
    write_vbs_launcher,
)
from tests.fixture_gen.build_profile import build_synthetic_profile


def test_backup_archive(tmp_path: Path) -> None:
    profile = build_synthetic_profile(tmp_path / "profile")
    data = tmp_path / "data"
    settings = load_settings(data_dir=data, source=profile)
    run_snapshot_once(settings)
    result = backup_archive(settings.archive_db, settings.backups_dir)
    assert result["ok"] is True
    assert Path(result["path"]).is_file()
    assert result["bytes"] > 0


def test_daemon_max_cycles(tmp_path: Path) -> None:
    profile = build_synthetic_profile(tmp_path / "profile")
    data = tmp_path / "data"
    settings = load_settings(data_dir=data, source=profile)
    stop = threading.Event()
    # ensure_single=False: developer machines often already run slackcache daemon
    # (Windows named mutex Local\slackcache-daemon); this test covers cycle cadence.
    result = run_daemon(
        settings,
        ensure_single=False,
        max_cycles=1,
        poll_interval_s=0.05,
        full_pass_interval_s=60.0,
        stop_event=stop,
    )
    assert result["ok"] is True
    assert result["metrics"]["cycles"] >= 1
    assert result["metrics"]["full_triggers"] >= 1


def test_task_xml_contains_daemon() -> None:
    launcher = Path(r"C:\Users\me\AppData\Local\slackcache\scripts\daemon-silent.vbs")
    xml = generate_task_xml(
        command=[r"C:\tools\slackcache.exe"],
        data_dir=Path(r"D:\data"),
        launcher_path=launcher,
    )
    assert "slackcache-daemon" in xml or "slackcache" in xml
    assert "daemon" in xml
    assert "--ensure-single" in xml
    assert "IgnoreNew" in xml
    assert "PT5M" in xml
    # Silent install: Hidden task + GUI-subsystem wscript host (no console flash).
    assert "<Hidden>true</Hidden>" in xml
    assert "wscript.exe" in xml
    assert "daemon-silent.vbs" in xml
    assert "//nologo" in xml
    assert "//B" in xml


def test_task_xml_quotes_spaced_launcher_and_data_dir() -> None:
    launcher = Path(r"C:\Users\Test User\AppData\Local\slackcache\scripts\daemon-silent.vbs")
    xml = generate_task_xml(
        command=[r"C:\Program Files\slackcache\slackcache.exe"],
        data_dir=Path(r"D:\Slack Data"),
        launcher_path=launcher,
    )
    assert "--data-dir" in xml
    assert r"D:\Slack Data" in xml or "D:\\Slack Data" in xml
    # list2cmdline must quote the spaced launcher path in Arguments.
    assert "Test User" in xml
    assert "daemon-silent.vbs" in xml


def test_vbs_launcher_uses_encoded_command_payload() -> None:
    argv = [
        r"C:\Program Files\app\slackcache.exe",
        "daemon",
        "--ensure-single",
        "--data-dir",
        r"D:\O'Brien Data",
        "D:\\",
        r"D:\%USERNAME%\Slack Data",
    ]
    vbs = generate_vbs_launcher(argv=argv, work=r"C:\Program Files\app")
    # Outer VBS only sees EncodedCommand base64 (no raw %VAR% for Shell.Run to expand).
    assert "EncodedCommand" in vbs
    assert "%USERNAME%" not in vbs
    assert "powershell.exe" in vbs
    assert "sh.Run(cmd, 0, True)" in vbs
    assert "If Err.Number <> 0 Then WScript.Quit 1" in vbs
    assert "WScript.Quit rc" in vbs
    # Decoded payload must still carry list2cmdline-escaped paths.
    import base64
    import re

    match = re.search(r"EncodedCommand ([A-Za-z0-9+/=]+)", vbs)
    assert match is not None
    ps = base64.b64decode(match.group(1)).decode("utf-16-le")
    # PowerShell single-quote escaping doubles apostrophes.
    assert "O''Brien Data" in ps
    assert r"%USERNAME%" in ps
    assert "CreateNoWindow=$true" in ps
    assert "catch{exit 1}" in ps


@pytest.mark.skipif(sys.platform != "win32" or not shutil.which("wscript.exe"), reason="Windows wscript only")
def test_vbs_launcher_roundtrip_argv_exit_and_encoding(tmp_path: Path) -> None:
    """Execute UTF-16 VBS launcher: argv round-trip, nonzero child exit, missing exe."""
    import json

    # Non-ASCII + spaces in both work and launcher directories (WSH needs UTF-16 BOM).
    work = tmp_path / "Program Files" / "José App"
    work.mkdir(parents=True)
    out_path = tmp_path / "argv.json"
    script = work / "dump_argv.py"
    script.write_text(
        "import ctypes, json, sys\n"
        "hwnd = ctypes.windll.kernel32.GetConsoleWindow()\n"
        "vis = bool(ctypes.windll.user32.IsWindowVisible(hwnd)) if hwnd else False\n"
        f"json.dump({{'argv': sys.argv[1:], 'hwnd': int(hwnd), 'visible': vis}}, "
        f"open(r'''{out_path}''', 'w', encoding='utf-8'))\n"
        "raise SystemExit(int(sys.argv[1]) if sys.argv[1:] and sys.argv[1].isdigit() else 0)\n",
        encoding="utf-8",
    )
    vbs_dir = tmp_path / "User Space" / "José"
    expected_args = ["0", "--data-dir", "D:\\", 'quote"me', "café", r"%USERNAME%"]
    vbs_path = vbs_dir / "daemon-silent.vbs"
    write_vbs_launcher(
        vbs_path,
        argv=[sys.executable, str(script), *expected_args],
        work=str(work),
    )
    # BOM-marked UTF-16 LE
    raw = vbs_path.read_bytes()
    assert raw[:2] == b"\xff\xfe"

    ok = subprocess.run(
        ["wscript.exe", "//nologo", "//B", str(vbs_path)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert ok.returncode == 0
    payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert payload["argv"] == expected_args
    # wscript GUI host + Run window style 0: child must not show a visible console.
    assert payload["visible"] is False

    # Child nonzero exit must propagate through wscript.
    vbs_fail = vbs_dir / "fail.vbs"
    write_vbs_launcher(
        vbs_fail,
        argv=[sys.executable, str(script), "7"],
        work=str(work),
    )
    failed = subprocess.run(
        ["wscript.exe", "//nologo", "//B", str(vbs_fail)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert failed.returncode == 7

    bad_path = vbs_dir / "missing.vbs"
    write_vbs_launcher(
        bad_path,
        argv=[str(tmp_path / "missing.exe"), "daemon"],
        work=str(work),
    )
    bad = subprocess.run(
        ["wscript.exe", "//nologo", "//B", str(bad_path)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert bad.returncode != 0


def test_encryption_spike_decision() -> None:
    report = run_encryption_spike()
    assert report["decision"] == "bitlocker_efs_vault_only"
    assert "stdlib_sqlite" in report
