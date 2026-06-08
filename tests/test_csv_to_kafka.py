"""
Tests for producer/csv_to_kafka.py
Run with: PYTHONPATH=producer python -m pytest tests/test_csv_to_kafka.py -v
"""
import os
import sys
import tempfile
import pytest

# Ensure producer is on path (conftest.py also does this, but be explicit)
_repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_producer_dir = os.path.join(_repo_root, "producer")
if _producer_dir not in sys.path:
    sys.path.insert(0, _producer_dir)

from csv_to_kafka import _infer_file, _topic_name, build_events_from_csv


class MockConfig:
    """Minimal config stand-in for _topic_name."""
    topic_prefix = "prod."


# ---------------------------------------------------------------------------
# _infer_file
# ---------------------------------------------------------------------------

def test__infer_file_first_match_wins(tmp_path):
    """Should return the first existing candidate."""
    (tmp_path / "patients.csv").write_text("header\n")
    (tmp_path / "patient.csv").write_text("header\n")

    result = _infer_file(["patients.csv", "patient.csv"], str(tmp_path))
    assert result is not None
    assert result.endswith("patients.csv")


def test__infer_file_second_match_wins_when_first_missing(tmp_path):
    """Should return second pattern when first doesn't exist."""
    (tmp_path / "encounter.csv").write_text("header\n")

    result = _infer_file(["encounters.csv", "encounter.csv"], str(tmp_path))
    assert result is not None
    assert result.endswith("encounter.csv")


def test__infer_file_no_match_returns_none(tmp_path):
    """Should return None when no patterns match."""
    result = _infer_file(["nonexistent.csv", "also_missing.csv"], str(tmp_path))
    assert result is None


# ---------------------------------------------------------------------------
# _topic_name
# ---------------------------------------------------------------------------

def test__topic_name_with_prefix():
    cfg = MockConfig()
    assert _topic_name(cfg, "patient_events") == "prod.patient_events"


def test__topic_name_without_prefix():
    """When topic_prefix is empty string, name is passed through unchanged."""
    class EmptyPrefixConfig:
        topic_prefix = ""

    cfg = EmptyPrefixConfig()
    assert _topic_name(cfg, "encounter_events") == "encounter_events"


def test__topic_name_dlq():
    cfg = MockConfig()
    assert _topic_name(cfg, "invalid_healthcare_events_dlq") == "prod.invalid_healthcare_events_dlq"


# ---------------------------------------------------------------------------
# build_events_from_csv
# ---------------------------------------------------------------------------

def test__build_events_from_csv_patients(tmp_path):
    """patients.csv should produce patient events with correct fields."""
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    csv_dir.joinpath("patients.csv").write_text(
        "id,birthDate,gender,maritalStatus\np-001,1985-03-20,M,M\n"
    )

    events = build_events_from_csv(str(csv_dir))
    assert len(events) == 1
    e = events[0]
    assert e["event_type"] == "patient"
    assert e["patient_id"] == "p-001"
    assert e["gender"] == "M"


def test__build_events_from_csv_encounters(tmp_path):
    """encounters.csv should produce encounter events."""
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    csv_dir.joinpath("encounters.csv").write_text(
        "id,patient,provider,encounterClass,start,stop,base_encounter_cost,total_claim_cost\n"
        "e-001,p-001,org-1,emergency,2020-02-01T08:00:00,2020-02-01T09:00:00,500,700\n"
    )

    events = build_events_from_csv(str(csv_dir))
    assert len(events) == 1
    e = events[0]
    assert e["event_type"] == "encounter"
    assert e["encounter_id"] == "e-001"
    assert e["patient_id"] == "p-001"
    assert e["encounter_class"] == "emergency"


def test__build_events_from_csv_conditions(tmp_path):
    """conditions.csv should produce condition events."""
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    csv_dir.joinpath("conditions.csv").write_text(
        "id,patient,code,description,start\n"
        "c-001,p-001,J06.9,Acute upper respiratory infection,2020-03-01T10:00:00\n"
    )

    events = build_events_from_csv(str(csv_dir))
    assert len(events) == 1
    e = events[0]
    assert e["event_type"] == "condition"
    assert e["condition_code"] == "J06.9"


def test__build_events_from_csv_medications(tmp_path):
    """medications.csv should produce medication events."""
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    csv_dir.joinpath("medications.csv").write_text(
        "id,patient,code,description,start,quantity\n"
        "m-001,p-001,N02BE71,Paracetamol 500mg,2020-03-05T08:00:00,20\n"
    )

    events = build_events_from_csv(str(csv_dir))
    assert len(events) == 1
    e = events[0]
    assert e["event_type"] == "medication"
    assert e["medication_code"] == "N02BE71"
    assert e["quantity"] == 20.0


def test__build_events_from_csv_claims(tmp_path):
    """claims.csv should produce claim events."""
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    csv_dir.joinpath("claims.csv").write_text(
        "id,patient,encounter,claim_amount,date\n"
        "cl-001,p-001,e-001,1500.00,2020-03-01T12:00:00\n"
    )

    events = build_events_from_csv(str(csv_dir))
    assert len(events) == 1
    e = events[0]
    assert e["event_type"] == "claim"
    assert e["claim_amount"] == 1500.0


def test__build_events_from_csv_multiple_file_types(tmp_path):
    """Should load all available CSV types in one call."""
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    csv_dir.joinpath("patients.csv").write_text("id,birthDate,gender\np-001,1980-01-01,M\n")
    csv_dir.joinpath("encounters.csv").write_text(
        "id,patient,start,stop\n"
        "e-001,p-001,2020-01-01T00:00:00,2020-01-01T01:00:00\n"
    )
    csv_dir.joinpath("conditions.csv").write_text(
        "id,patient,code,description,start\n"
        "c-001,p-001,J06.9,x,2020-01-01T00:00:00\n"
    )
    csv_dir.joinpath("medications.csv").write_text(
        "id,patient,code,description,start\n"
        "m-001,p-001,N02BE71,x,2020-01-01T00:00:00\n"
    )
    csv_dir.joinpath("claims.csv").write_text(
        "id,patient,encounter,claim_amount,date\n"
        "cl-001,p-001,e-001,100,2020-01-01T00:00:00\n"
    )

    events = build_events_from_csv(str(csv_dir))
    assert len(events) == 5
    types = {e["event_type"] for e in events}
    assert types == {"patient", "encounter", "condition", "medication", "claim"}


def test__build_events_from_csv_empty_directory(tmp_path):
    """Should return empty list when no CSVs found."""
    events = build_events_from_csv(str(tmp_path))
    assert events == []


def test__build_events_from_csv_skip_rows_without_patient_id(tmp_path):
    """patients.csv rows without id should be skipped."""
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    csv_dir.joinpath("patients.csv").write_text(
        "id,birthDate,gender\np-001,1980-01-01,M\n,1981-01-01,F\n"
    )

    events = build_events_from_csv(str(csv_dir))
    # Only the row with a valid patient id should be included
    assert len(events) == 1
    assert events[0]["patient_id"] == "p-001"