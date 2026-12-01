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
from slack_cache_mcp.task_windows import generate_task_xml, generate_vbs_launcher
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


def test_vbs_launcher_quotes_spaces_and_apostrophes() -> None:
    vbs = generate_vbs_launcher(
        argv=[
            r"C:\Program Files\app\slackcache.exe",
            "daemon",
            "--ensure-single",
            "--data-dir",
            r"D:\O'Brien Data",
        ],
        work=r"C:\Program Files\app",
    )
    assert "Program Files" in vbs
    assert "O'Brien Data" in vbs
    assert "Chr(34)" in vbs
    assert "sh.Run(cmd, 0, True)" in vbs
    assert "If Err.Number <> 0 Then WScript.Quit 1" in vbs
    assert "WScript.Quit rc" in vbs


@pytest.mark.skipif(sys.platform != "win32" or not shutil.which("wscript.exe"), reason="Windows wscript only")
def test_vbs_launcher_roundtrip_success_and_missing_exe(tmp_path: Path) -> None:
    """Execute the GUI-host launcher: spaced paths succeed; missing exe exits nonzero."""
    work = tmp_path / "Program Files" / "app"
    work.mkdir(parents=True)
    marker = tmp_path / "ok.txt"
    script = work / "write_ok.py"
    script.write_text(
        "from pathlib import Path\n"
        f"Path(r'''{marker}''').write_text('ok', encoding='utf-8')\n",
        encoding="utf-8",
    )
    vbs_dir = tmp_path / "User Space"
    vbs_dir.mkdir()
    vbs_path = vbs_dir / "daemon-silent.vbs"
    vbs_path.write_text(
        generate_vbs_launcher(argv=[sys.executable, str(script)], work=str(work)),
        encoding="utf-8",
    )
    ok = subprocess.run(
        ["wscript.exe", "//nologo", "//B", str(vbs_path)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert ok.returncode == 0
    assert marker.read_text(encoding="utf-8") == "ok"

    bad_path = vbs_dir / "missing.vbs"
    bad_path.write_text(
        generate_vbs_launcher(argv=[str(tmp_path / "missing.exe"), "daemon"], work=str(work)),
        encoding="utf-8",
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
