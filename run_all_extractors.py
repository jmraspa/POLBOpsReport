#!/usr/bin/env python3
"""Run all port-data extractors and atomically upsert one canonical CSV.

The runner uses one UTC run timestamp for every source, requires all enabled
extractors to succeed, validates the combined batch, resolves identical keys
only when the records themselves agree, and writes once through common_schema.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from common_schema import FIELDS, build_record_key, upsert_csv, validate_record
from cargonav_extract import extract_cargonav
from pola_signal_extract import extract_pola_signal

DEFAULT_OUTPUT_FILE = Path(os.getenv("OUTPUT_FILE", "data/port_operations_daily.csv"))

Extractor = Callable[..., list[dict[str, Any]]]
EXTRACTORS: dict[str, Extractor] = {
    "cargonav": extract_cargonav,
    "pola_signal": extract_pola_signal,
}


def _configured_sources(raw: str | None) -> list[str]:
    """Parse a comma-separated source list while preserving declared order."""
    if not raw:
        return list(EXTRACTORS)
    sources = [item.strip().lower() for item in raw.split(",") if item.strip()]
    unknown = sorted(set(sources) - set(EXTRACTORS))
    if unknown:
        raise ValueError(
            f"Unknown extractor(s): {', '.join(unknown)}. "
            f"Available: {', '.join(EXTRACTORS)}"
        )
    if len(sources) != len(set(sources)):
        raise ValueError("An extractor may be enabled only once")
    return sources


def _without_run_metadata(record: dict[str, Any]) -> dict[str, Any]:
    """Return fields that should agree for duplicate keys in one run."""
    ignored = {
        "record_key",
        "snapshot_date",
        "snapshot_timestamp_utc",
        "source_last_refresh_utc",
        "source_url",
        "attributes_json",
    }
    return {field: record.get(field, "") for field in FIELDS if field not in ignored}


def validate_batch(records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Validate and deduplicate one run before touching the persistent CSV.

    An identical business key may legitimately appear twice when an API exposes
    the same result in overlapping response branches. Such rows are collapsed
    only when all analytical fields and values agree. Conflicting duplicates
    fail the run because choosing one silently could corrupt the dataset.
    """
    by_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for incoming in records:
        record = dict(incoming)
        validate_record(record)
        expected_key = build_record_key(record)
        supplied_key = record.get("record_key", "")
        if supplied_key and supplied_key != expected_key:
            raise ValueError(
                f"Invalid record_key for {record.get('source_system')} / "
                f"{record.get('source_dataset')} / {record.get('metric')}"
            )
        record["record_key"] = expected_key
        by_key[expected_key].append(record)

    clean: list[dict[str, Any]] = []
    conflicts: list[str] = []
    collapsed = 0
    for key, group in by_key.items():
        winner = group[0]
        if len(group) > 1:
            baseline = _without_run_metadata(winner)
            if any(_without_run_metadata(candidate) != baseline for candidate in group[1:]):
                sample = winner
                conflicts.append(
                    f"{key[:12]} {sample.get('port_code')} "
                    f"{sample.get('source_system')} {sample.get('source_dataset')} "
                    f"{sample.get('record_date')} {sample.get('metric')}"
                )
                continue
            collapsed += len(group) - 1
        clean.append(winner)

    if conflicts:
        preview = "; ".join(conflicts[:10])
        suffix = "" if len(conflicts) <= 10 else f"; plus {len(conflicts) - 10} more"
        raise ValueError(f"Conflicting duplicate business keys: {preview}{suffix}")
    if collapsed:
        logging.warning("Collapsed %d identical duplicate records within this run", collapsed)
    if not clean:
        raise ValueError("All extractors returned zero records; refusing to overwrite the CSV")
    return clean


def summarize(records: Iterable[dict[str, Any]]) -> None:
    records = list(records)
    by_source = Counter((r["port_code"], r["source_system"]) for r in records)
    by_dataset = Counter((r["source_system"], r["source_dataset"]) for r in records)
    logging.info("Combined batch contains %d canonical records", len(records))
    for (port, source), count in sorted(by_source.items()):
        logging.info("Batch source %s / %s: %d records", port, source, count)
    for (source, dataset), count in sorted(by_dataset.items()):
        logging.info("Batch dataset %s / %s: %d records", source, dataset, count)


def run_all(
    output_file: Path = DEFAULT_OUTPUT_FILE,
    sources: list[str] | None = None,
    run_timestamp: datetime | None = None,
    *,
    dry_run: bool = False,
) -> tuple[int, int]:
    """Execute enabled sources with one timestamp and write once.

    Returns ``(total_rows_after_upsert, current_batch_rows)``. In dry-run mode,
    total_rows equals the validated batch size because no persistent file is read
    or changed.
    """
    sources = sources or list(EXTRACTORS)
    unknown = sorted(set(sources) - set(EXTRACTORS))
    if unknown:
        raise ValueError(f"Unknown extractor(s): {', '.join(unknown)}")

    run_timestamp = run_timestamp or datetime.now(timezone.utc)
    if run_timestamp.tzinfo is None:
        run_timestamp = run_timestamp.replace(tzinfo=timezone.utc)
    run_timestamp = run_timestamp.astimezone(timezone.utc)

    logging.info("Run timestamp: %s", run_timestamp.isoformat())
    logging.info("Enabled extractors: %s", ", ".join(sources))

    combined: list[dict[str, Any]] = []
    failures: list[str] = []
    for source in sources:
        extractor = EXTRACTORS[source]
        try:
            records = extractor(run_timestamp=run_timestamp)
            if not records:
                raise RuntimeError("extractor returned zero records")
            combined.extend(records)
            logging.info("Extractor %s returned %d records", source, len(records))
        except Exception as exc:
            logging.exception("Extractor failed: %s", source)
            failures.append(f"{source}: {exc}")

    if failures:
        raise RuntimeError(
            "One or more extractors failed; output was not changed: "
            + "; ".join(failures)
        )

    validated = validate_batch(combined)
    summarize(validated)
    if dry_run:
        logging.info("Dry run complete; %s was not changed", output_file)
        return len(validated), len(validated)

    total, incoming = upsert_csv(output_file, validated)
    logging.info(
        "Atomic upsert complete: %d total records in %s; %d records in current batch",
        total,
        output_file,
        incoming,
    )
    return total, incoming


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_FILE,
        help=f"Canonical CSV path (default: {DEFAULT_OUTPUT_FILE})",
    )
    parser.add_argument(
        "--sources",
        default=os.getenv("ENABLED_EXTRACTORS", ""),
        help="Comma-separated extractors: cargonav,pola_signal",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Extract and validate without reading or writing the persistent CSV",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    sources = _configured_sources(args.sources)
    run_all(args.output, sources=sources, dry_run=args.dry_run)
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        sys.exit(main())
    except Exception:
        logging.exception("Combined port-data extraction failed")
        sys.exit(1)
