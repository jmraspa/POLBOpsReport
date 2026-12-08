#!/usr/bin/env python3
"""Shared schema and idempotent CSV utilities for San Pedro Bay port data.

Source-specific extractors should emit dictionaries through ``make_record``.
This module owns canonical field names, normalization, validation, stable record
keys, and atomic upserts. It intentionally contains no HTTP or API logic.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import re
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

SCHEMA_VERSION = "2.0"

PORTS = {
    "USLAX": {"port_name": "Port of Los Angeles"},
    "USLGB": {"port_name": "Port of Long Beach"},
}

TIME_GRAINS = {"event", "day", "week", "snapshot", "rolling_period"}
AGGREGATION_METHODS = {
    "average", "count", "distinct_count", "latest", "ratio", "sum"
}

# Stable output order for CSV and Power BI.
FIELDS = [
    "record_key",
    "schema_version",
    "port_code",
    "port_name",
    "source_system",
    "source_dataset",
    "source_metric",
    "source_category",
    "record_date",
    "period_start_date",
    "period_end_date",
    "time_grain",
    "entity_type",
    "entity",
    "terminal",
    "shift",
    "cargo_direction",
    "load_status",
    "inventory_status",
    "transport_mode",
    "movement_direction",
    "equipment_length_ft",
    "dwell_lower_days",
    "dwell_upper_days",
    "dwell_band",
    "rolling_period_days",
    "metric",
    "value",
    "unit",
    "aggregation_method",
    "snapshot_date",
    "snapshot_timestamp_utc",
    "source_last_refresh_utc",
    "source_url",
    "attributes_json",
]

# Snapshot metadata is excluded so a new run updates an existing business record.
KEY_FIELDS = [
    "port_code",
    "source_system",
    "source_dataset",
    "record_date",
    "period_start_date",
    "period_end_date",
    "time_grain",
    "entity_type",
    "entity",
    "terminal",
    "shift",
    "cargo_direction",
    "load_status",
    "inventory_status",
    "transport_mode",
    "movement_direction",
    "equipment_length_ft",
    "dwell_lower_days",
    "dwell_upper_days",
    "rolling_period_days",
    "metric",
    "unit",
    "aggregation_method",
]

_BLANK = {None: ""}
_INT_FIELDS = {
    "equipment_length_ft",
    "dwell_lower_days",
    "dwell_upper_days",
    "rolling_period_days",
}


def clean_text(value: Any) -> str:
    """Return trimmed text; null-like values become an empty string."""
    if value is None:
        return ""
    return re.sub(r"\s+", " ", str(value).strip())


def canonical_token(value: Any) -> str:
    """Normalize a dimension token to lowercase snake_case."""
    text = clean_text(value).lower().replace("&", " and ")
    text = re.sub(r"[^a-z0-9]+", "_", text)
    return text.strip("_")


def iso_date(value: Any) -> str:
    """Normalize a date/datetime/ISO string to YYYY-MM-DD."""
    if value in (None, ""):
        return ""
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = clean_text(value)
    # All current APIs provide an ISO date prefix, including offset timestamps.
    if re.match(r"^\d{4}-\d{2}-\d{2}", text):
        return text[:10]
    raise ValueError(f"Unsupported date value: {value!r}")


def utc_timestamp(value: Any) -> str:
    """Normalize a timestamp to an ISO-8601 UTC value where possible."""
    if value in (None, ""):
        return ""
    if isinstance(value, (int, float)):
        # Port Optimizer epoch values are milliseconds.
        seconds = float(value) / 1000 if abs(float(value)) > 10_000_000_000 else float(value)
        return datetime.fromtimestamp(seconds, tz=timezone.utc).isoformat()
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    text = clean_text(value)
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text  # Preserve source value if the API uses a non-ISO representation.
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def numeric(value: Any) -> int | float:
    """Normalize a numeric API value and reject booleans/non-finite values."""
    if isinstance(value, bool) or value in (None, ""):
        raise ValueError(f"Metric value must be numeric, got {value!r}")
    if isinstance(value, (int, float)):
        result = value
    else:
        text = clean_text(value).replace(",", "")
        result = float(text) if any(c in text.lower() for c in (".", "e")) else int(text)
    if isinstance(result, float) and not math.isfinite(result):
        raise ValueError(f"Metric value must be finite, got {value!r}")
    return result


def compact_json(value: Any) -> str:
    if value in (None, ""):
        return "{}"
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            value = {"source_value": value}
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def dwell_label(lower: Any, upper: Any) -> str:
    """Create a human-readable inclusive day label from an exclusive upper bound."""
    if lower in (None, ""):
        return ""
    low = int(lower)
    return f"{low}+ days" if upper in (None, "") else f"{low}-{int(upper) - 1} days"


def make_record(
    *,
    port_code: str,
    source_system: str,
    source_dataset: str,
    record_date: Any,
    metric: str,
    value: Any,
    unit: str,
    aggregation_method: str,
    period_start_date: Any = "",
    period_end_date: Any = "",
    time_grain: str = "day",
    source_metric: str = "",
    source_category: str = "",
    entity_type: str = "",
    entity: str = "",
    terminal: str = "",
    shift: str = "",
    cargo_direction: str = "",
    load_status: str = "",
    inventory_status: str = "",
    transport_mode: str = "",
    movement_direction: str = "",
    equipment_length_ft: Any = "",
    dwell_lower_days: Any = "",
    dwell_upper_days: Any = "",
    dwell_band: str = "",
    rolling_period_days: Any = "",
    snapshot_date: Any = "",
    snapshot_timestamp_utc: Any = "",
    source_last_refresh_utc: Any = "",
    source_url: str = "",
    attributes: Any = None,
) -> dict[str, Any]:
    """Build, validate, and key one canonical long-form observation."""
    if port_code not in PORTS:
        raise ValueError(f"Unknown port_code {port_code!r}; expected one of {sorted(PORTS)}")

    grain = canonical_token(time_grain)
    method = canonical_token(aggregation_method)
    if grain not in TIME_GRAINS:
        raise ValueError(f"Unsupported time_grain {time_grain!r}")
    if method not in AGGREGATION_METHODS:
        raise ValueError(f"Unsupported aggregation_method {aggregation_method!r}")

    rec: dict[str, Any] = {field: "" for field in FIELDS}
    rec.update(
        schema_version=SCHEMA_VERSION,
        port_code=port_code,
        port_name=PORTS[port_code]["port_name"],
        source_system=clean_text(source_system),
        source_dataset=canonical_token(source_dataset),
        source_metric=clean_text(source_metric),
        source_category=clean_text(source_category),
        record_date=iso_date(record_date),
        period_start_date=iso_date(period_start_date),
        period_end_date=iso_date(period_end_date),
        time_grain=grain,
        entity_type=canonical_token(entity_type),
        entity=clean_text(entity),
        terminal=clean_text(terminal),
        shift=canonical_token(shift),
        cargo_direction=canonical_token(cargo_direction),
        load_status=canonical_token(load_status),
        inventory_status=canonical_token(inventory_status),
        transport_mode=canonical_token(transport_mode),
        movement_direction=canonical_token(movement_direction),
        metric=canonical_token(metric),
        value=numeric(value),
        unit=canonical_token(unit),
        aggregation_method=method,
        snapshot_date=iso_date(snapshot_date),
        snapshot_timestamp_utc=utc_timestamp(snapshot_timestamp_utc),
        source_last_refresh_utc=utc_timestamp(source_last_refresh_utc),
        source_url=clean_text(source_url),
        attributes_json=compact_json(attributes),
    )

    for field, raw in (
        ("equipment_length_ft", equipment_length_ft),
        ("dwell_lower_days", dwell_lower_days),
        ("dwell_upper_days", dwell_upper_days),
        ("rolling_period_days", rolling_period_days),
    ):
        rec[field] = "" if raw in (None, "") else int(raw)

    rec["dwell_band"] = clean_text(dwell_band) or dwell_label(
        rec["dwell_lower_days"], rec["dwell_upper_days"]
    )
    validate_record(rec)
    rec["record_key"] = build_record_key(rec)
    return rec


def validate_record(record: Mapping[str, Any]) -> None:
    required = (
        "port_code", "source_system", "source_dataset", "record_date",
        "time_grain", "metric", "unit", "aggregation_method",
    )
    missing = [field for field in required if record.get(field) in (None, "")]
    if missing:
        raise ValueError(f"Missing required fields: {', '.join(missing)}")
    if record.get("dwell_upper_days") not in (None, "") and record.get("dwell_lower_days") not in (None, ""):
        if int(record["dwell_upper_days"]) <= int(record["dwell_lower_days"]):
            raise ValueError("dwell_upper_days must be greater than dwell_lower_days")
    start, end = record.get("period_start_date", ""), record.get("period_end_date", "")
    if start and end and start > end:
        raise ValueError("period_start_date cannot be after period_end_date")


def build_record_key(record: Mapping[str, Any]) -> str:
    """Return a stable business-grain key, excluding value and run metadata."""
    identity = "|".join(clean_text(record.get(field, "")) for field in KEY_FIELDS)
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def read_records(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    missing = set(FIELDS) - set(rows[0].keys()) if rows else set()
    if missing:
        raise ValueError(
            f"{path} uses an older/incompatible schema; missing columns: {sorted(missing)}"
        )
    return {row["record_key"]: row for row in rows if row.get("record_key")}


def upsert_csv(path: Path, incoming: Iterable[Mapping[str, Any]]) -> tuple[int, int]:
    """Atomically upsert records. Returns (total rows, incoming rows)."""
    existing = read_records(path)
    count = 0
    for item in incoming:
        row = dict(item)
        validate_record(row)
        row["record_key"] = build_record_key(row)
        existing[row["record_key"]] = {field: row.get(field, "") for field in FIELDS}
        count += 1

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    sort_fields = (
        "record_date", "port_code", "metric", "terminal", "entity",
        "transport_mode", "movement_direction", "shift", "dwell_lower_days",
    )
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, extrasaction="raise")
        writer.writeheader()
        writer.writerows(
            sorted(existing.values(), key=lambda row: tuple(clean_text(row.get(f, "")) for f in sort_fields))
        )
    temporary.replace(path)
    return len(existing), count
