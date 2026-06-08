import csv
from datetime import datetime
from typing import Any, Dict, Optional


def _get_case_insensitive(row: Dict[str, Any], *keys: str) -> Optional[Any]:
    """
    Synthea CSV columns are usually uppercase (e.g. START, STOP, PATIENT),
    but some variants (or our previous code) may use different casing.
    This helper tries exact keys first, then falls back to case-insensitive match.
    """
    for k in keys:
        if k in row:
            return row.get(k)

    lowered = {str(col).lower(): col for col in row.keys()}
    for k in keys:
        kk = k.lower()
        if kk in lowered:
            return row.get(lowered[kk])

    return None


def _parse_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    s = str(value).strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _parse_int(value: Any) -> Optional[int]:
    if value is None:
        return None
    s = str(value).strip()
    if not s:
        return None
    try:
        return int(float(s))
    except ValueError:
        return None


def _parse_time_iso8601(value: Any) -> Optional[str]:
    """
    Synthea CSV typically contains times like:
      2020-01-01T00:00:00
    We output SQL timestamp format (YYYY-MM-DD HH:mm:ss) expected by Flink SQL JSON parser.
    """
    if value is None:
        return None
    s = str(value).strip()
    if not s:
        return None

    # Fast path
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        pass

    # Try common Synthea format: keep as-is only if it resembles an ISO string
    if "T" in s:
        return s.replace("T", " ").split("+")[0].split("Z")[0]
    return None


def map_patient_row(row: Dict[str, Any], patient_id: str) -> Dict[str, Any]:
    # Minimal event: enough to support joins in Flink.
    birth_date = _get_case_insensitive(row, "birthDate", "birth_date")
    return {
        "event_type": "patient",
        "patient_id": patient_id,
        "event_time": _parse_time_iso8601(birth_date) or datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        "gender": _get_case_insensitive(row, "gender"),
        "birth_date": birth_date,
        "marital_status": _get_case_insensitive(row, "maritalStatus", "marital_status"),
    }


def map_encounter_row(row: Dict[str, Any]) -> Dict[str, Any]:
    encounter_id = _get_case_insensitive(row, "id", "encounter_id", "encounterId")
    patient_id = _get_case_insensitive(row, "patient", "patient_id")
    organization_id = _get_case_insensitive(row, "provider", "organization_id")

    start_raw = _get_case_insensitive(row, "start", "start_time")
    stop_raw = _get_case_insensitive(row, "stop", "stop_time")

    start_time = _parse_time_iso8601(start_raw)
    stop_time = _parse_time_iso8601(stop_raw)

    return {
        "event_type": "encounter",
        "encounter_id": encounter_id,
        "patient_id": patient_id,
        "organization_id": organization_id,
        "encounter_class": _get_case_insensitive(
            row, "encounterClass", "encounter_class", "encounterclass"
        ),
        "start_time": start_time,
        "stop_time": stop_time,
        "base_encounter_cost": _parse_float(_get_case_insensitive(row, "base_encounter_cost")),
        "total_claim_cost": _parse_float(_get_case_insensitive(row, "total_claim_cost")),
    }


def map_condition_row(row: Dict[str, Any]) -> Dict[str, Any]:
    condition_id = _get_case_insensitive(row, "id", "condition_id")
    patient_id = _get_case_insensitive(row, "patient", "patient_id")
    code = _get_case_insensitive(row, "code", "condition_code")
    description = _get_case_insensitive(row, "description", "condition_description")

    onset_raw = _get_case_insensitive(
        row, "start", "onset", "onsetDateTime", "ONSET", "START"
    )
    onset = _parse_time_iso8601(onset_raw)

    return {
        "event_type": "condition",
        "condition_id": condition_id,
        "patient_id": patient_id,
        "condition_code": code,
        "condition_description": description,
        "event_time": onset or datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
    }


def map_medication_row(row: Dict[str, Any]) -> Dict[str, Any]:
    medication_id = _get_case_insensitive(row, "id", "medication_id")
    patient_id = _get_case_insensitive(row, "patient", "patient_id")

    code = _get_case_insensitive(row, "code", "medication_code")
    description = _get_case_insensitive(row, "description", "medication_description")

    start_raw = _get_case_insensitive(row, "start", "start_time")
    start = _parse_time_iso8601(start_raw)

    return {
        "event_type": "medication",
        "medication_id": medication_id,
        "patient_id": patient_id,
        "medication_code": code,
        "medication_description": description,
        "event_time": start or datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        "quantity": _parse_float(_get_case_insensitive(row, "quantity", "QUANTITY")),
    }


def map_claim_row(row: Dict[str, Any]) -> Dict[str, Any]:
    # Synthea claims.csv (uppercase headers) includes OUTSTANDING* but not a clear
    # "total cost" field in this trimmed export. For portfolio purposes we treat
    # OUTSTANDING1 as claim_amount.
    claim_id = _get_case_insensitive(row, "id", "claim_id")
    patient_id = _get_case_insensitive(row, "patient", "patient_id", "PATIENTID")
    encounter_id = _get_case_insensitive(row, "encounter", "encounter_id", "APPOINTMENTID")

    claim_amount_raw = _get_case_insensitive(row, "claim_amount", "totalCost", "amount", "OUTSTANDING1")
    amount = _parse_float(claim_amount_raw)

    event_time_raw = _get_case_insensitive(row, "date", "start_time", "claim_date", "SERVICEDATE", "CURRENTILLNESSDATE")
    event_time = _parse_time_iso8601(event_time_raw)

    return {
        "event_type": "claim",
        "claim_id": claim_id,
        "patient_id": patient_id,
        "encounter_id": encounter_id,
        "claim_amount": amount,
        "event_time": event_time or datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
    }


def validate_event(event: Dict[str, Any]) -> Optional[str]:
    """
    Return reason string if invalid, else None.
    Minimal validation. Flink cleaning job will also validate more.
    """
    et = event.get("event_type")
    if et not in {"patient", "encounter", "condition", "medication", "claim"}:
        return f"unsupported_event_type:{et}"

    # DLQ-ready validations
    if et in {"encounter"}:
        if not event.get("patient_id"):
            return "missing_patient_id"
        if not event.get("encounter_id"):
            return "missing_encounter_id"
        if not event.get("start_time") or not event.get("stop_time"):
            return "missing_encounter_time"
        if event.get("stop_time") and event.get("start_time"):
            try:
                st = datetime.fromisoformat(event["start_time"])
                sp = datetime.fromisoformat(event["stop_time"])
                if sp < st:
                    return "encounter_end_before_start"
            except Exception:
                return "malformed_timestamp"

    if et in {"claim"}:
        if not event.get("patient_id"):
            return "missing_patient_id"
        if event.get("claim_amount") is None:
            return "missing_claim_amount"
        if event.get("claim_amount") is not None and event["claim_amount"] < 0:
            return "negative_claim_cost"
        if not event.get("event_time"):
            return "malformed_timestamp"

    if et in {"condition"}:
        if not event.get("patient_id"):
            return "missing_patient_id"
        if not event.get("condition_code"):
            return "empty_condition_code"

    if et in {"medication"}:
        if not event.get("patient_id"):
            return "missing_patient_id"
        if not event.get("medication_code"):
            return "empty_medication_code"

    return None
