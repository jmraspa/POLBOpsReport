#!/usr/bin/env python3
"""Port of Long Beach CargoNav extractor using the shared v2 schema.

This module fetches and normalizes CargoNav endpoints. It does not write the
combined CSV itself; the future runner will call ``extract_cargonav`` together
with the POLA extractor and then use ``common_schema.upsert_csv`` once.

Run this file directly to write/test a POLB-only v2 CSV.
"""
from __future__ import annotations

import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

from common_schema import make_record, upsert_csv

BASE_URL = os.getenv("CARGONAV_BASE_URL", "https://core-api.port-scih.com").rstrip("/")
OUTPUT_FILE = Path(os.getenv("OUTPUT_FILE", "data/port_operations_daily.csv"))
TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "30"))
MAX_RETRIES = int(os.getenv("HTTP_MAX_RETRIES", "3"))

PORT_CODE = "USLGB"
SOURCE_SYSTEM = "CargoNav"
USER_AGENT = "SCAG-San-Pedro-Bay-Port-Data/2.0"

ENDPOINTS = {
    "average_terminal_gate_turn_time": "/v1/charts/average-terminal-gate-turn-time",
    "container_inventory": "/v2/charts/container-inventory",
    "container_vessel_arrivals": "/v1/charts/container-vessel-arrivals",
    "dwell_by_day": "/v2/charts/dwell-by-day",
    "import_dwell": "/v2/charts/import-dwell",
    "operating_capacity": "/v1/charts/operating-capacity",
    "projected_weekly_teus_by_mode": "/v1/charts/projected-weekly-teus-by-mode",
    "projected_weekly_teu_volume": "/v1/charts/projected-weekly-teu-volume",
    "projected_weekly_vessel_calls": "/v1/charts/projected-weekly-vessel-calls",
    "terminal_flow_truck_activity": "/v2/charts/terminal-flow-truck-activity",
    "vessels_at_berth": "/v1/charts/vessels-at-berth",
}


def _base_kwargs(
    dataset: str,
    source_url: str,
    run_timestamp: datetime,
    *,
    source_metric: str = "",
    source_category: str = "",
    source_last_refresh: Any = "",
    attributes: Any = None,
) -> dict[str, Any]:
    return {
        "port_code": PORT_CODE,
        "source_system": SOURCE_SYSTEM,
        "source_dataset": dataset,
        "source_metric": source_metric,
        "source_category": source_category,
        "snapshot_date": run_timestamp.date(),
        "snapshot_timestamp_utc": run_timestamp,
        "source_last_refresh_utc": source_last_refresh,
        "source_url": source_url,
        "attributes": attributes,
    }


def _week_end(start: Any) -> str:
    text = str(start)[:10]
    return (datetime.fromisoformat(text).date() + timedelta(days=6)).isoformat()


def _require_equal_lengths(dataset: str, payload: dict[str, Any], keys: list[str]) -> int:
    lengths = {key: len(payload[key]) for key in keys}
    if len(set(lengths.values())) != 1:
        raise ValueError(f"Array length mismatch in {dataset}: {lengths}")
    return next(iter(lengths.values()))


def _normalize_parallel_series(
    dataset: str,
    payload: dict[str, Any],
    date_key: str,
    series: dict[str, dict[str, str]],
    source_url: str,
    run_timestamp: datetime,
    *,
    time_grain: str = "day",
) -> list[dict[str, Any]]:
    keys = [date_key, *series]
    size = _require_equal_lengths(dataset, payload, keys)
    rows: list[dict[str, Any]] = []
    for index in range(size):
        record_date = payload[date_key][index]
        for source_field, dimensions in series.items():
            kwargs = dict(dimensions)
            rows.append(
                make_record(
                    **_base_kwargs(
                        dataset,
                        source_url,
                        run_timestamp,
                        source_metric=source_field,
                        source_category=kwargs.pop("source_category", ""),
                    ),
                    record_date=record_date,
                    period_start_date=record_date if time_grain == "week" else "",
                    period_end_date=_week_end(record_date) if time_grain == "week" else "",
                    time_grain=time_grain,
                    value=payload[source_field][index],
                    **kwargs,
                )
            )
    return rows


def normalize_cargonav(
    dataset: str,
    payload: Any,
    source_url: str,
    run_timestamp: datetime,
) -> list[dict[str, Any]]:
    """Normalize one CargoNav response into canonical v2 records."""
    if dataset == "average_terminal_gate_turn_time":
        record_date = payload["date"]
        rows = []
        for item in payload["averageTerminalGateTurnTimes"]:
            for source_field, shift in (("dayMinutes", "day"), ("nightMinutes", "night")):
                rows.append(
                    make_record(
                        **_base_kwargs(dataset, source_url, run_timestamp, source_metric=source_field),
                        record_date=record_date,
                        time_grain="day",
                        terminal=item["location"],
                        shift=shift,
                        metric="average_terminal_transaction_time",
                        value=item[source_field],
                        unit="minutes",
                        aggregation_method="average",
                    )
                )
        return rows

    if dataset == "container_inventory":
        return _normalize_parallel_series(
            dataset,
            payload,
            "labels",
            {
                "importData": {
                    "metric": "terminal_container_inventory",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "cargo_direction": "import",
                    "load_status": "loaded",
                    "source_category": "import",
                },
                "exportData": {
                    "metric": "terminal_container_inventory",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "cargo_direction": "export",
                    "load_status": "loaded",
                    "source_category": "export",
                },
                "emptyData": {
                    "metric": "terminal_container_inventory",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "load_status": "empty",
                    "source_category": "empty",
                },
            },
            source_url,
            run_timestamp,
        )

    if dataset == "dwell_by_day":
        # CargoNav bands: 0-3, 4-8, 9-12, and 13+ days.
        return _normalize_parallel_series(
            dataset,
            payload,
            "labels",
            {
                "dwell0To3": {
                    "metric": "terminal_container_inventory_by_dwell",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "dwell_lower_days": 0,
                    "dwell_upper_days": 4,
                    "source_category": "0-3 days",
                },
                "dwell4To8": {
                    "metric": "terminal_container_inventory_by_dwell",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "dwell_lower_days": 4,
                    "dwell_upper_days": 9,
                    "source_category": "4-8 days",
                },
                "dwell9To12": {
                    "metric": "terminal_container_inventory_by_dwell",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "dwell_lower_days": 9,
                    "dwell_upper_days": 13,
                    "source_category": "9-12 days",
                },
                "dwell13To999": {
                    "metric": "terminal_container_inventory_by_dwell",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "dwell_lower_days": 13,
                    "dwell_upper_days": "",
                    "source_category": "13+ days",
                },
            },
            source_url,
            run_timestamp,
        )

    if dataset == "import_dwell":
        return _normalize_parallel_series(
            dataset,
            payload,
            "dates",
            {
                "local9": {
                    "metric": "import_containers_dwell_9_plus",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "cargo_direction": "import",
                    "transport_mode": "local_truck",
                    "dwell_lower_days": 9,
                    "dwell_upper_days": "",
                    "source_category": "local",
                },
                "ipi9": {
                    "metric": "import_containers_dwell_9_plus",
                    "unit": "containers",
                    "aggregation_method": "count",
                    "cargo_direction": "import",
                    "transport_mode": "intermodal_rail",
                    "dwell_lower_days": 9,
                    "dwell_upper_days": "",
                    "source_category": "IPI",
                },
            },
            source_url,
            run_timestamp,
        )

    if dataset == "terminal_flow_truck_activity":
        return _normalize_parallel_series(
            dataset,
            payload,
            "flowDate",
            {
                "loadedIn": {
                    "metric": "truck_gate_moves",
                    "unit": "moves",
                    "aggregation_method": "sum",
                    "transport_mode": "truck",
                    "movement_direction": "ingate",
                    "load_status": "loaded",
                    "source_category": "loaded_in",
                },
                "loadedOut": {
                    "metric": "truck_gate_moves",
                    "unit": "moves",
                    "aggregation_method": "sum",
                    "transport_mode": "truck",
                    "movement_direction": "outgate",
                    "load_status": "loaded",
                    "source_category": "loaded_out",
                },
                "emptyIn": {
                    "metric": "truck_gate_moves",
                    "unit": "moves",
                    "aggregation_method": "sum",
                    "transport_mode": "truck",
                    "movement_direction": "ingate",
                    "load_status": "empty",
                    "source_category": "empty_in",
                },
                "emptyOut": {
                    "metric": "truck_gate_moves",
                    "unit": "moves",
                    "aggregation_method": "sum",
                    "transport_mode": "truck",
                    "movement_direction": "outgate",
                    "load_status": "empty",
                    "source_category": "empty_out",
                },
            },
            source_url,
            run_timestamp,
        )

    if dataset == "projected_weekly_teu_volume":
        return _normalize_parallel_series(
            dataset,
            payload,
            "dates",
            {
                "importLoaded": {
                    "metric": "projected_teu",
                    "unit": "teu",
                    "aggregation_method": "sum",
                    "cargo_direction": "import",
                    "load_status": "loaded",
                    "source_category": "import_loaded",
                },
                "exportLoaded": {
                    "metric": "projected_teu",
                    "unit": "teu",
                    "aggregation_method": "sum",
                    "cargo_direction": "export",
                    "load_status": "loaded",
                    "source_category": "export_loaded",
                },
                "empties": {
                    "metric": "projected_teu",
                    "unit": "teu",
                    "aggregation_method": "sum",
                    "load_status": "empty",
                    "source_category": "empty",
                },
            },
            source_url,
            run_timestamp,
            time_grain="week",
        )

    if dataset == "projected_weekly_teus_by_mode":
        keys = [
            "dw_year", "dw_week", "dw_date", "imp_local", "imp_ondock",
            "imp_offdock", "exp_local", "exp_ondock", "exp_offdock",
        ]
        size = _require_equal_lengths(dataset, payload, keys)
        mapping = {
            "imp_local": ("import", "local_truck"),
            "imp_ondock": ("import", "on_dock_rail"),
            "imp_offdock": ("import", "off_dock_rail"),
            "exp_local": ("export", "local_truck"),
            "exp_ondock": ("export", "on_dock_rail"),
            "exp_offdock": ("export", "off_dock_rail"),
        }
        rows = []
        for index in range(size):
            start = payload["dw_date"][index]
            for source_field, (direction, mode) in mapping.items():
                rows.append(
                    make_record(
                        **_base_kwargs(
                            dataset,
                            source_url,
                            run_timestamp,
                            source_metric=source_field,
                            source_category=f"{direction}_{mode}",
                            attributes={
                                "dw_year": payload["dw_year"][index],
                                "dw_week": payload["dw_week"][index],
                            },
                        ),
                        record_date=start,
                        period_start_date=start,
                        period_end_date=_week_end(start),
                        time_grain="week",
                        cargo_direction=direction,
                        transport_mode=mode,
                        metric="projected_teu_by_mode",
                        value=payload[source_field][index],
                        unit="teu",
                        aggregation_method="sum",
                    )
                )
        return rows

    if dataset == "projected_weekly_vessel_calls":
        rows = []
        for item in payload:
            attributes = {key: value for key, value in item.items() if key not in ("date", "vessel_calls")}
            rows.append(
                make_record(
                    **_base_kwargs(
                        dataset,
                        source_url,
                        run_timestamp,
                        source_metric="vessel_calls",
                        attributes=attributes,
                    ),
                    record_date=item["date"],
                    period_start_date=item["date"],
                    period_end_date=_week_end(item["date"]),
                    time_grain="week",
                    metric="projected_vessel_calls",
                    value=item["vessel_calls"],
                    unit="vessel_calls",
                    aggregation_method="count",
                )
            )
        return rows

    if dataset == "operating_capacity":
        rows = []
        for item in payload:
            for source_field, metric, unit in (
                ("totalContainerSlots", "terminal_operating_capacity", "container_slots"),
                ("totalContainers", "terminal_container_inventory", "containers"),
            ):
                rows.append(
                    make_record(
                        **_base_kwargs(dataset, source_url, run_timestamp, source_metric=source_field),
                        record_date=item["date"],
                        time_grain="day",
                        metric=metric,
                        value=item[source_field],
                        unit=unit,
                        aggregation_method="count",
                    )
                )
        return rows

    if dataset == "container_vessel_arrivals":
        rows = []
        for item in payload:
            rows.append(
                make_record(
                    **_base_kwargs(
                        dataset,
                        source_url,
                        run_timestamp,
                        source_metric="vessel_arrival",
                        source_category=item.get("terminal", ""),
                        source_last_refresh=item.get("latest_refresh", ""),
                        attributes={
                            "eta_utc": item.get("eta"),
                            "vessel_capacity_teu": item.get("TEU"),
                        },
                    ),
                    record_date=item["eta"],
                    time_grain="event",
                    entity_type="vessel",
                    entity=item["vessel_name"],
                    terminal=item.get("terminal", ""),
                    metric="projected_vessel_arrival",
                    value=1,
                    unit="vessel",
                    aggregation_method="count",
                )
            )
        return rows

    if dataset == "vessels_at_berth":
        rows = []
        for item in payload["data"]:
            rows.append(
                make_record(
                    **_base_kwargs(
                        dataset,
                        source_url,
                        run_timestamp,
                        source_metric="vessel_at_berth",
                        source_category=item.get("location", ""),
                        source_last_refresh=item.get("latest_refresh", ""),
                        attributes={
                            "arrival_date_utc": item.get("arrival_date"),
                            "vessel_capacity_teu": item.get("vessel_teu"),
                        },
                    ),
                    record_date=item["arrival_date"],
                    time_grain="event",
                    entity_type="vessel",
                    entity=item["vessel_name"],
                    terminal=item.get("location", ""),
                    metric="vessel_at_berth",
                    value=1,
                    unit="vessel",
                    aggregation_method="count",
                )
            )
        return rows

    raise KeyError(f"Unsupported CargoNav dataset: {dataset}")


def fetch_json(session: requests.Session, url: str) -> Any:
    """Fetch JSON with bounded exponential backoff."""
    last_error: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = session.get(url, timeout=TIMEOUT_SECONDS)
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < MAX_RETRIES:
                time.sleep(2 ** (attempt - 1))
    raise RuntimeError(f"Failed after {MAX_RETRIES} attempts: {url}: {last_error}")


def extract_cargonav(
    session: requests.Session | None = None,
    run_timestamp: datetime | None = None,
) -> list[dict[str, Any]]:
    """Fetch all CargoNav datasets and return canonical records.

    The function is all-or-nothing: if one endpoint fails, it raises and returns
    no partial result to the caller.
    """
    run_timestamp = run_timestamp or datetime.now(timezone.utc)
    if run_timestamp.tzinfo is None:
        run_timestamp = run_timestamp.replace(tzinfo=timezone.utc)

    owned_session = session is None
    session = session or requests.Session()
    session.headers.update({"Accept": "application/json", "User-Agent": USER_AGENT})

    records: list[dict[str, Any]] = []
    failures: list[str] = []
    try:
        for dataset, path in ENDPOINTS.items():
            url = f"{BASE_URL}{path}"
            try:
                payload = fetch_json(session, url)
                normalized = normalize_cargonav(dataset, payload, url, run_timestamp)
                records.extend(normalized)
                logging.info("CargoNav %s: %d normalized rows", dataset, len(normalized))
            except Exception as exc:  # retain every endpoint failure in one error
                logging.exception("CargoNav endpoint failed: %s", dataset)
                failures.append(f"{dataset}: {exc}")
    finally:
        if owned_session:
            session.close()

    if failures:
        raise RuntimeError("CargoNav extraction failed: " + "; ".join(failures))
    return records


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    records = extract_cargonav()
    total, incoming = upsert_csv(OUTPUT_FILE, records)
    logging.info(
        "Wrote %d deduplicated records to %s (%d normalized this run)",
        total,
        OUTPUT_FILE,
        incoming,
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        logging.exception("CargoNav extraction failed")
        sys.exit(1)
