"""Versioned prospective forecast features and matured-label semantics."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
CONTRACT_ROOT = ROOT / "contracts"
FEATURE_CONTRACT_PATH = CONTRACT_ROOT / "wildfire_operational_forecast_24h_v1.json"
LABEL_CONTRACT_PATH = CONTRACT_ROOT / "firms_matured_cell_window_event_24h_v1.json"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_contract(path: Path, expected_id: str) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    version = value.get("schema_version") if isinstance(value, dict) else None
    if (not isinstance(value, dict)
            or not isinstance(version, int)
            or isinstance(version, bool)
            or version != 1
            or value.get("contract_id") != expected_id):
        raise ValueError(f"prospective_contract_invalid:{path.name}")
    return value


FEATURE_CONTRACT = _read_contract(
    FEATURE_CONTRACT_PATH, "wildfire_operational_forecast_24h_v1"
)
LABEL_CONTRACT = _read_contract(
    LABEL_CONTRACT_PATH, "firms_matured_cell_window_event_24h_v1"
)
FEATURE_CONTRACT_ID = str(FEATURE_CONTRACT["contract_id"])
FEATURE_CONTRACT_VERSION = int(FEATURE_CONTRACT["schema_version"])
FEATURE_CONTRACT_SHA256 = _sha256(FEATURE_CONTRACT_PATH)
FEATURE_AVAILABILITY = FEATURE_CONTRACT.get("feature_availability")
FEATURE_AVAILABILITY_SEMANTICS = (
    FEATURE_AVAILABILITY.get("semantics")
    if isinstance(FEATURE_AVAILABILITY, dict) else None
)
LABEL_CONTRACT_ID = str(LABEL_CONTRACT["contract_id"])
LABEL_CONTRACT_SHA256 = _sha256(LABEL_CONTRACT_PATH)
PREDICTOR_COLUMNS = tuple(
    item["name"] for item in (FEATURE_CONTRACT.get("predictors") or [])
    if isinstance(item, dict) and isinstance(item.get("name"), str)
)
REQUIRED_KEY_COLUMNS = tuple(FEATURE_CONTRACT.get("key_columns", []))
_predictor_records = FEATURE_CONTRACT.get("predictors")
if (not isinstance(_predictor_records, list)
        or len(PREDICTOR_COLUMNS) != len(_predictor_records)
        or not PREDICTOR_COLUMNS or len(PREDICTOR_COLUMNS) != len(set(PREDICTOR_COLUMNS))
        or REQUIRED_KEY_COLUMNS != ("grid_id", "issue_time_utc", "source_vintage_id")
        or FEATURE_CONTRACT.get("label_contract_id") != LABEL_CONTRACT["contract_id"]
        or not isinstance(FEATURE_AVAILABILITY, dict)
        or FEATURE_AVAILABILITY.get("required_by") != "issue_time_utc"
        or FEATURE_AVAILABILITY.get("availability_timestamp_column") != "weather_available_at_utc"
        or FEATURE_AVAILABILITY.get("requires_response_received_by_issue_time") is not True
        or FEATURE_AVAILABILITY.get("requires_provider_publication_time_verified") is not False
        or FEATURE_AVAILABILITY.get("local_response_receipt_before_issue_is_sufficient") is not True
        or not isinstance(FEATURE_AVAILABILITY_SEMANTICS, str)
        or not FEATURE_AVAILABILITY_SEMANTICS
        or any(not isinstance(item, dict) or item.get("dtype") != "float32"
               for item in _predictor_records)):
    raise ValueError("prospective_feature_contract_shape_invalid")


def candidate_contract_fields() -> dict[str, Any]:
    """Fields a candidate manifest pins to the exact feature contract file."""
    return {
        "feature_contract_id": FEATURE_CONTRACT_ID,
        "feature_schema_version": FEATURE_CONTRACT_VERSION,
        "feature_contract_sha256": FEATURE_CONTRACT_SHA256,
        "predictor_columns": list(PREDICTOR_COLUMNS),
        "label_contract_id": LABEL_CONTRACT_ID,
        "label_contract_sha256": LABEL_CONTRACT_SHA256,
    }


def candidate_matches_contract(manifest: dict[str, Any]) -> bool:
    schema_version = manifest.get("schema_version")
    weather = manifest.get("weather")
    return (
        isinstance(schema_version, int) and not isinstance(schema_version, bool)
        and schema_version == 1
        and all(manifest.get(key) == value
                for key, value in candidate_contract_fields().items())
        and isinstance(weather, dict)
        and weather.get("response_received_by_issue_time") is True
        and weather.get("availability_semantics") == FEATURE_AVAILABILITY_SEMANTICS
    )
