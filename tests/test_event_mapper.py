"""
Tests for producer/event_mapper.py
Run with: PYTHONPATH=producer python -m pytest tests/test_event_mapper.py -v
"""
import pytest
from datetime import datetime

# Import the module under test (conftest.py ensures producer is on path)
from event_mapper import (
    _get_case_insensitive,
    _parse_float,
    _parse_int,
    _parse_time_iso8601,
    map_patient_row,
    map_encounter_row,
    validate_event,
)


# ---------------------------------------------------------------------------
# _get_case_insensitive
# ---------------------------------------------------------------------------

def test__get_case_insensitive_exact_match():
    row = {"START": "2020-01-01", "stop": "2020-01-02"}
    assert _get_case_insensitive(row, "START") == "2020-01-01"
    assert _get_case_insensitive(row, "stop") == "2020-01-02"


def test__get_case_insensitive_case_insensitive_fallback():
    """When exact key not found, should fall back to case-insensitive match."""
    row = {"birthdate": "1990-05-15", "GENDER": "M"}
    assert _get_case_insensitive(row, "birthDate", "birth_date") == "1990-05-15"
    assert _get_case_insensitive(row, "gender") == "M"


def test__get_case_insensitive_missing_returns_none():
    row = {"foo": "bar"}
    assert _get_case_insensitive(row, "missing", "also_missing") is None


def test__get_case_insensitive_empty_row():
    assert _get_case_insensitive({}, "any_key") is None


def test__get_case_insensitive_mixed_case_header():
    row = {"PatieNT": "p-123", "Id": "p-456"}
    assert _get_case_insensitive(row, "patient", "PATIENT", "patient") == "p-123"
    assert _get_case_insensitive(row, "id", "ID", "Id") == "p-456"


# ---------------------------------------------------------------------------
# _parse_float
# ---------------------------------------------------------------------------

def test__parse_float_valid():
    assert _parse_float("123.45") == 123.45
    assert _parse_float(99.0) == 99.0
    assert _parse_float(42) == 42.0


def test__parse_float_none():
    assert _parse_float(None) is None


def test__parse_float_empty_string():
    assert _parse_float("") is None


def test__parse_float_whitespace():
    assert _parse_float("   ") is None


def test__parse_float_invalid():
    assert _parse_float("not-a-number") is None
    assert _parse_float("1.2.3") is None


# ---------------------------------------------------------------------------
# _parse_int
# ---------------------------------------------------------------------------

def test__parse_int_valid():
    assert _parse_int("42") == 42
    assert _parse_int(100) == 100
    assert _parse_int("3.9") == 3  # floors


def test__parse_int_none():
    assert _parse_int(None) is None


def test__parse_int_empty_string():
    assert _parse_int("") is None


def test__parse_int_invalid():
    assert _parse_int("abc") is None


# ---------------------------------------------------------------------------
# _parse_time_iso8601
# ---------------------------------------------------------------------------

def test__parse_time_iso8601_standard_format():
    result = _parse_time_iso8601("2020-01-15T10:30:00")
    assert result == "2020-01-15 10:30:00"


def test__parse_time_iso8601_with_z_suffix():
    result = _parse_time_iso8601("2020-06-01T00:00:00Z")
    assert result == "2020-06-01 00:00:00"


def test__parse_time_iso8601_with_offset():
    result = _parse_time_iso8601("2020-01-01T12:00:00+05:30")
    assert "2020-01-01" in result


def test__parse_time_iso8601_none():
    assert _parse_time_iso8601(None) is None


def test__parse_time_iso8601_empty_string():
    assert _parse_time_iso8601("") is None


def test__parse_time_iso8601_invalid():
    assert _parse_time_iso8601("not-a-date") is None


# ---------------------------------------------------------------------------
# map_patient_row
# ---------------------------------------------------------------------------

def test__map_patient_row_valid():
    row = {
        "id": "p-001",
        "birthDate": "1985-03-20",
        "gender": "M",
        "maritalStatus": "M",
    }
    result = map_patient_row(row, "p-001")
    assert result["event_type"] == "patient"
    assert result["patient_id"] == "p-001"
    assert result["gender"] == "M"
    assert result["birth_date"] == "1985-03-20"
    assert result["marital_status"] == "M"


def test__map_patient_row_missing_birthdate():
    """Missing birth date should fall back to current time."""
    row = {"id": "p-002", "gender": "F"}
    result = map_patient_row(row, "p-002")
    assert result["event_type"] == "patient"
    assert result["birth_date"] is None
    # event_time should be a valid formatted datetime string
    datetime.strptime(result["event_time"], "%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------------------
# map_encounter_row
# ---------------------------------------------------------------------------

def test__map_encounter_row_valid():
    row = {
        "id": "e-001",
        "patient": "p-001",
        "provider": "org-001",
        "encounterClass": "emergency",
        "start": "2020-02-01T08:00:00",
        "stop": "2020-02-01T09:30:00",
        "base_encounter_cost": "1500.00",
        "total_claim_cost": "2000.00",
    }
    result = map_encounter_row(row)
    assert result["event_type"] == "encounter"
    assert result["encounter_id"] == "e-001"
    assert result["patient_id"] == "p-001"
    assert result["organization_id"] == "org-001"
    assert result["encounter_class"] == "emergency"
    assert result["start_time"] == "2020-02-01 08:00:00"
    assert result["stop_time"] == "2020-02-01 09:30:00"
    assert result["base_encounter_cost"] == 1500.0
    assert result["total_claim_cost"] == 2000.0


def test__map_encounter_row_missing_optional_fields():
    """Missing optional fields should result in None."""
    row = {"id": "e-002", "patient": "p-002"}
    result = map_encounter_row(row)
    assert result["encounter_id"] == "e-002"
    assert result["patient_id"] == "p-002"
    assert result["encounter_class"] is None
    assert result["start_time"] is None


# ---------------------------------------------------------------------------
# validate_event
# ---------------------------------------------------------------------------

def test__validate_event_valid_encounter():
    event = {
        "event_type": "encounter",
        "encounter_id": "e-001",
        "patient_id": "p-001",
        "start_time": "2020-01-01 10:00:00",
        "stop_time": "2020-01-01 11:00:00",
    }
    assert validate_event(event) is None


def test__validate_event_missing_patient_id():
    event = {
        "event_type": "encounter",
        "encounter_id": "e-001",
        "start_time": "2020-01-01 10:00:00",
        "stop_time": "2020-01-01 11:00:00",
    }
    assert validate_event(event) == "missing_patient_id"


def test__validate_event_missing_encounter_time():
    event = {
        "event_type": "encounter",
        "encounter_id": "e-001",
        "patient_id": "p-001",
    }
    assert validate_event(event) == "missing_encounter_time"


def test__validate_event_stop_before_start():
    event = {
        "event_type": "encounter",
        "encounter_id": "e-001",
        "patient_id": "p-001",
        "start_time": "2020-01-01 12:00:00",
        "stop_time": "2020-01-01 10:00:00",
    }
    assert validate_event(event) == "encounter_end_before_start"


def test__validate_event_unsupported_type():
    event = {"event_type": "unknown_type"}
    assert validate_event(event) == "unsupported_event_type:unknown_type"


def test__validate_event_condition_valid():
    event = {
        "event_type": "condition",
        "patient_id": "p-001",
        "condition_code": "J06.9",
    }
    assert validate_event(event) is None


def test__validate_event_condition_missing_code():
    event = {
        "event_type": "condition",
        "patient_id": "p-001",
    }
    assert validate_event(event) == "empty_condition_code"


def test__validate_event_medication_valid():
    event = {
        "event_type": "medication",
        "patient_id": "p-001",
        "medication_code": "N02BE71",
    }
    assert validate_event(event) is None


def test__validate_event_claim_valid():
    event = {
        "event_type": "claim",
        "patient_id": "p-001",
        "claim_amount": 500.0,
        "event_time": "2020-01-01 10:00:00",
    }
    assert validate_event(event) is None


def test__validate_event_claim_negative_amount():
    event = {
        "event_type": "claim",
        "patient_id": "p-001",
        "claim_amount": -10.0,
        "event_time": "2020-01-01 10:00:00",
    }
    assert validate_event(event) == "negative_claim_cost"


def test__validate_event_claim_missing_amount():
    event = {
        "event_type": "claim",
        "patient_id": "p-001",
        "event_time": "2020-01-01 10:00:00",
    }
    assert validate_event(event) == "missing_claim_amount"


def test__validate_event_patient_valid():
    """Patient events have no extra validation beyond event_type check."""
    event = {
        "event_type": "patient",
        "patient_id": "p-001",
    }
    assert validate_event(event) is None