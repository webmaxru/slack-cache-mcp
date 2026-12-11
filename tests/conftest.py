"""Shared fixtures — synthetic data only."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.fixture_gen.build_profile import build_synthetic_profile


@pytest.fixture(scope="session")
def synthetic_profile(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("synth-profile")
    return build_synthetic_profile(root)


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    d = tmp_path / "slackcache-data"
    d.mkdir()
    return d


@pytest.fixture(autouse=True)
def _file_backed_device_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Avoid Windows CI keyring flakiness across multi-snapshot tests.

    Credential Manager can verify at create then fail to reload in the same
    process (especially under pytest-xdist), leaving device.json without
    recoverable private keys. Force file-backed secrets for all tests that
    go through ``ensure_local_device`` / ``bundle.load_or_create_device``.
    Direct ``device.load_or_create_device(..., prefer_keyring=False)`` callers
    are unchanged.
    """
    import slack_cache_mcp.sync.bundle as bundle_mod
    import slack_cache_mcp.sync.device as device_mod

    def _file_backed(
        data_dir: Path, *, label: str = "local", prefer_keyring: bool = True
    ):
        return device_mod.load_or_create_device(
            data_dir, label=label, prefer_keyring=False
        )

    monkeypatch.setattr(bundle_mod, "load_or_create_device", _file_backed)
