"""Characterization tests for shared directory field-merge helpers (opt pass)."""

from __future__ import annotations

from slack_cache_mcp.store.sqlite.repo import (
    _REPAIR_HLC_KEY,
    _UNKNOWN_FIELD_HLC,
    _directory_apply_repair_hlc,
    _directory_row_wins,
    _directory_seed_field_hlcs,
    _directory_take_field,
    _loads_dict,
)


def test_directory_seed_skips_nulls_and_applies_repair() -> None:
    seeded = _directory_seed_field_hlcs(
        (("name", "general"), ("topic", None), ("purpose", "hi")),
        hlc="10-0-dev1",
        incoming_field_hlcs={_REPAIR_HLC_KEY: "9-0-dev1", "purpose": "8-0-dev1"},
        fill_nulls_only=False,
    )
    # name has no incoming clock → unknown when peer clocks provided
    assert seeded["name"] == _UNKNOWN_FIELD_HLC
    assert "topic" not in seeded
    assert seeded["purpose"] == "8-0-dev1"
    assert seeded[_REPAIR_HLC_KEY] == "9-0-dev1"


def test_directory_seed_local_write_uses_row_hlc() -> None:
    seeded = _directory_seed_field_hlcs(
        (("name", "general"),),
        hlc="10-0-dev1",
        incoming_field_hlcs=None,
        fill_nulls_only=False,
    )
    assert seeded == {"name": "10-0-dev1"}


def test_directory_take_fill_nulls_only() -> None:
    clocks: dict[str, str] = {"name": "1-0-a"}
    assert (
        _directory_take_field(
            clocks,
            "name",
            "old",
            "new",
            hlc="2-0-a",
            incoming_field_hlcs=None,
            force_fields=False,
            effective_fill_nulls=True,
        )
        == "old"
    )
    assert (
        _directory_take_field(
            clocks,
            "topic",
            None,
            "hello",
            hlc="2-0-a",
            incoming_field_hlcs=None,
            force_fields=False,
            effective_fill_nulls=True,
        )
        == "hello"
    )
    assert clocks["topic"] == _UNKNOWN_FIELD_HLC


def test_directory_take_force_fields_respects_field_clock() -> None:
    clocks = {"name": "5-0-a"}
    kept = _directory_take_field(
        clocks,
        "name",
        "kept",
        "incoming",
        hlc="9-0-b",
        incoming_field_hlcs={"name": "4-0-b"},  # older than stored
        force_fields=True,
        effective_fill_nulls=False,
    )
    assert kept == "kept"
    assert clocks["name"] == "5-0-a"


def test_directory_row_wins_and_repair() -> None:
    assert _directory_row_wins(
        hlc="2-0-a", existing_updated_hlc="1-0-a", effective_fill_nulls=False
    )
    assert not _directory_row_wins(
        hlc="2-0-a", existing_updated_hlc="1-0-a", effective_fill_nulls=True
    )
    clocks: dict[str, str] = {}
    _directory_apply_repair_hlc(
        clocks,
        force_fields=True,
        effective_fill_nulls=False,
        incoming_field_hlcs={_REPAIR_HLC_KEY: "3-0-a"},
    )
    assert clocks[_REPAIR_HLC_KEY] == "3-0-a"


def test_loads_dict_tolerant() -> None:
    assert _loads_dict(None) == {}
    assert _loads_dict("not-json") == {}
    assert _loads_dict("[1]") == {}
    assert _loads_dict('{"a":1}') == {"a": 1}
