"""Tests for litter event scanning attributes without Home Assistant dependencies."""

from __future__ import annotations

from datetime import UTC, datetime
import importlib.util
import logging
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace


def _load_utils_module():
    """Load utils.py against isolated pypetkitapi and const stubs."""
    package_name = "_petkit_utils_test"
    package = ModuleType(package_name)
    package.__path__ = []

    const = ModuleType(f"{package_name}.const")
    const.LOGGER = logging.getLogger(package_name)
    const.EVENT_MAPPING = {
        5: {
            0: {
                0: "auto_cleaning_completed",
                1: "periodic_cleaning_completed",
                2: "manual_cleaning_completed",
                3: "manual_cleaning_completed",
            }
        }
    }

    api = ModuleType("pypetkitapi")
    api.FOUNTAIN_WITH_CAMERA = ()
    api.LitterRecord = object
    api.RecordsItems = object
    api.WorkState = object

    wf = ModuleType("pypetkitapi.water_fountain_container")
    wf.WaterFountainRecord = type("WaterFountainRecord", (), {})

    previous_api = sys.modules.get("pypetkitapi")
    previous_wf = sys.modules.get("pypetkitapi.water_fountain_container")
    sys.modules[package_name] = package
    sys.modules[f"{package_name}.const"] = const
    sys.modules["pypetkitapi"] = api
    sys.modules["pypetkitapi.water_fountain_container"] = wf
    try:
        source = (
            Path(__file__).resolve().parents[1]
            / "custom_components"
            / "petkit"
            / "utils.py"
        )
        spec = importlib.util.spec_from_file_location(f"{package_name}.utils", source)
        assert spec and spec.loader
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module
    finally:
        for name in (f"{package_name}.utils", f"{package_name}.const", package_name):
            sys.modules.pop(name, None)
        if previous_api is None:
            sys.modules.pop("pypetkitapi", None)
        else:
            sys.modules["pypetkitapi"] = previous_api
        if previous_wf is None:
            sys.modules.pop("pypetkitapi.water_fountain_container", None)
        else:
            sys.modules["pypetkitapi.water_fountain_container"] = previous_wf


utils = _load_utils_module()


def _iso(ts_s: float) -> str:
    return datetime.fromtimestamp(ts_s, tz=UTC).isoformat()


def test_empty_records_return_all_none_attributes():
    """Return all-None attributes when litter_records is None or empty."""
    assert utils.get_litter_event_attributes(None) == {
        "last_event_at": None,
        "last_clean_completed_at": None,
        "last_clean_event": None,
        "last_pet_out_at": None,
    }
    assert utils.get_litter_event_attributes([]) == {
        "last_event_at": None,
        "last_clean_completed_at": None,
        "last_clean_event": None,
        "last_pet_out_at": None,
    }


def test_clean_over_not_masked_by_newer_pet_out():
    """A newer pet_out must not hide the latest completed cleaning timestamp."""
    clean_ts = 1_735_000_000
    pet_out_ts_ms = 1_735_000_600_000  # milliseconds

    records = [
        SimpleNamespace(
            timestamp=clean_ts,
            enum_event_type="clean_over",
            pet_name=None,
            content=SimpleNamespace(error=None),
            sub_content=[
                SimpleNamespace(
                    timestamp=clean_ts + 10,
                    event_type=5,
                    content=SimpleNamespace(result=0, start_reason=1),
                )
            ],
        ),
        SimpleNamespace(
            timestamp=pet_out_ts_ms,
            enum_event_type="pet_out",
            pet_name="Mimi",
            content=SimpleNamespace(error=None),
            sub_content=[
                SimpleNamespace(
                    timestamp=pet_out_ts_ms,
                    event_type=10,
                    content=SimpleNamespace(result=0, start_reason=0),
                )
            ],
        ),
    ]

    assert utils.map_litter_event(records) == "Mimi used the litter box"
    attrs = utils.get_litter_event_attributes(records)
    assert attrs == {
        "last_event_at": _iso(pet_out_ts_ms / 1000.0),
        "last_clean_completed_at": _iso(clean_ts + 10),
        "last_clean_event": "periodic_cleaning_completed",
        "last_pet_out_at": _iso(pet_out_ts_ms / 1000.0),
    }


def test_outer_clean_over_without_sub_content():
    """Outer clean_over records without sub_content are still recognized."""
    clean_ts = 1_735_100_000
    records = [
        SimpleNamespace(
            timestamp=clean_ts,
            enum_event_type="clean_over",
            content=SimpleNamespace(error=None),
            sub_content=[],
        )
    ]

    assert utils.map_litter_event(records) == "clean_over"
    attrs = utils.get_litter_event_attributes(records)
    assert attrs == {
        "last_event_at": _iso(clean_ts),
        "last_clean_completed_at": _iso(clean_ts),
        "last_clean_event": "clean_over",
        "last_pet_out_at": None,
    }


def test_failed_cleaning_sub_content_does_not_update_completed():
    """event_type == 5 with result != 0 must not count as clean completed."""
    records = [
        SimpleNamespace(
            timestamp=1_735_200_000,
            enum_event_type="clean_over_fail",
            content=SimpleNamespace(error="full"),
            sub_content=[
                SimpleNamespace(
                    timestamp=1_735_200_005,
                    event_type=5,
                    content=SimpleNamespace(result=2, start_reason=0),
                )
            ],
        )
    ]

    attrs = utils.get_litter_event_attributes(records)
    assert attrs == {
        "last_event_at": _iso(1_735_200_005),
        "last_clean_completed_at": None,
        "last_clean_event": None,
        "last_pet_out_at": None,
    }
