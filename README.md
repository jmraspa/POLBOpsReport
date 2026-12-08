# San Pedro Bay Port Operations Data Pipeline

A daily Python and GitHub Actions pipeline that collects public operational metrics for the **Port of Long Beach (POLB)** and **Port of Los Angeles (POLA)**, normalizes both sources into a shared analytical schema, deduplicates records at business-grain level, and maintains one Power BI-ready CSV.

## Data sources

| Source system | Port coverage | Request pattern | Main subject areas |
|---|---|---|---|
| CargoNav | Port of Long Beach (`USLGB`) | Public JSON `GET` endpoints | Projected vessel calls, projected TEUs, vessel arrivals, vessels at berth, inventory, dwell, truck activity, terminal capacity, gate transaction time |
| Port Optimizer Signal | Port of Los Angeles (`USLAX`) and Signal-defined POLB turn time | Public JSON `POST` searches | Import containers, planned vessels, berth activity, inbound vessels, appointments, turn time, inventory dwell, completed dwell, truck/rail moves |

Signal-derived POLB turn-time records are retained alongside CargoNav records because Signal uses the same turn-time definition for both ports. `source_system` and `source_dataset` keep those observations distinct.

## Repository structure

```text
.
├── common_schema.py
├── cargonav_extract.py
├── pola_signal_extract.py
├── run_all_extractors.py
├── requirements.txt
├── README.md
├── data/
│   └── port_operations_daily.csv        # generated and committed by the workflow
└── .github/
    └── workflows/
        └── port-operations-daily.yml
```

### File responsibilities

- **`common_schema.py`** defines the canonical v2 schema, data cleaning, validation, stable SHA-256 business keys, and atomic CSV upserts.
- **`cargonav_extract.py`** fetches and normalizes all POLB CargoNav endpoints.
- **`pola_signal_extract.py`** builds dynamic Signal POST bodies and normalizes POLA data plus comparable Signal POLB turn-time data.
- **`run_all_extractors.py`** runs enabled sources with one timestamp, requires all enabled sources to succeed, validates the combined batch, and performs one CSV upsert.
- **`port-operations-daily.yml`** runs the pipeline in GitHub Actions, verifies the output, commits changes, and uploads an artifact.

## Output dataset

Default output:

```text
data/port_operations_daily.csv
```

The dataset is long-form. One row represents one metric observation at a defined business grain.

### Canonical fields

| Field group | Columns |
|---|---|
| Identity | `record_key`, `schema_version`, `port_code`, `port_name` |
| Provenance | `source_system`, `source_dataset`, `source_metric`, `source_category`, `source_url` |
| Time | `record_date`, `period_start_date`, `period_end_date`, `time_grain`, `rolling_period_days` |
| Entity | `entity_type`, `entity`, `terminal`, `shift` |
| Cargo dimensions | `cargo_direction`, `load_status`, `inventory_status`, `transport_mode`, `movement_direction`, `equipment_length_ft` |
| Dwell dimensions | `dwell_lower_days`, `dwell_upper_days`, `dwell_band` |
| Observation | `metric`, `value`, `unit`, `aggregation_method` |
| Run metadata | `snapshot_date`, `snapshot_timestamp_utc`, `source_last_refresh_utc`, `attributes_json` |

### Key metric examples

```text
projected_vessel_calls
projected_vessel_arrival
vessel_at_berth
vessels_at_berth
average_time_at_berth
projected_teu
projected_teu_by_mode
projected_loaded_import_containers
terminal_container_inventory
terminal_container_inventory_by_dwell
import_containers_dwell_9_plus
average_terminal_transaction_time
average_queue_time
average_total_truck_turn_time
truck_gate_moves
gate_moves
estimated_appointments
fulfilled_appointments
average_completed_container_dwell
completed_container_dwell_distribution
container_moves
```

## Deduplication and update behavior

`record_key` is a deterministic SHA-256 key built from the business dimensions, including:

- port and source
- source dataset
- record/period dates
- time grain
- entity, terminal, and shift
- cargo, transport, movement, equipment, and dwell dimensions
- canonical metric, unit, and aggregation method

The key deliberately excludes:

```text
value
snapshot_date
snapshot_timestamp_utc
source_last_refresh_utc
attributes_json
```

As a result, each daily run performs an **upsert**, not a snapshot append:

- a newly observed business key is added;
- an existing key is updated with the latest value and metadata;
- records no longer returned by a rolling API window remain in the CSV;
- rerunning the workflow does not double-count the same observation.

The project does not maintain a daily snapshot archive or forecast-vintage history.

## Metric comparability rules

The shared schema aligns dimensions where definitions support alignment, but does not force unlike measures together.

### Direct or strong comparisons

- Projected vessel calls, subject to source coverage differences
- Vessels at berth
- Signal POLA versus Signal POLB terminal, queue, and total truck turn time
- Active container dwell at **9 or more days**, using the common 9–12 and 13+ bands

### Measures that must remain distinct

- CargoNav projected TEUs versus Signal projected import container counts
- CargoNav terminal transaction time versus Signal total truck turn time
- Active discharged-not-outgated dwell versus completed discharge-to-outgate dwell
- POLA 0–4 / 5–8 day bands versus POLB 0–3 / 4–8 day bands
- Container counts versus TEUs

Use `metric`, `unit`, `source_system`, `source_dataset`, and the explicit dimension columns when building Power BI measures.

## Local setup

Python 3.12 is recommended, matching GitHub Actions.

```bash
python -m venv .venv
```

Activate the virtual environment:

```bash
# Windows PowerShell
.venv\Scripts\Activate.ps1

# macOS or Linux
source .venv/bin/activate
```

Install dependencies:

```bash
python -m pip install --requirement requirements.txt
```

Compile all project files:

```bash
python -m py_compile \
  common_schema.py \
  cargonav_extract.py \
  pola_signal_extract.py \
  run_all_extractors.py
```

## Running the pipeline

### Validate both sources without writing

```bash
python run_all_extractors.py --dry-run
```

### Extract both sources and update the CSV

```bash
python run_all_extractors.py
```

### Test one source

```bash
python run_all_extractors.py --sources cargonav --dry-run
python run_all_extractors.py --sources pola_signal --dry-run
```

### Use a different output path

```bash
python run_all_extractors.py \
  --output data/port_operations_daily.csv
```

### Run an extractor independently

```bash
python cargonav_extract.py
python pola_signal_extract.py
```

For production, use `run_all_extractors.py`. The combined runner ensures that enabled sources succeed before the persistent CSV is updated.

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `OUTPUT_FILE` | `data/port_operations_daily.csv` | Persistent combined CSV path |
| `ENABLED_EXTRACTORS` | All registered extractors | Comma-separated `cargonav,pola_signal` |
| `HTTP_TIMEOUT_SECONDS` | CargoNav 30; Signal/workflow 45 | Per-request timeout |
| `HTTP_MAX_RETRIES` | `3` | Maximum request attempts |
| `CARGONAV_BASE_URL` | `https://core-api.port-scih.com` | CargoNav API host override |
| `POLA_SIGNAL_BASE_URL` | `https://signal.portoptimizer.com` | Signal host override |

No API key, browser cookie, username, or password is currently required by the captured public endpoints. Do not add browser security cookies or credentials to the repository.

## GitHub Actions workflow

Install the workflow at:

```text
.github/workflows/port-operations-daily.yml
```

The workflow:

1. Checks out the full repository history.
2. Sets up Python 3.12 with pip caching.
3. Installs `requests==2.32.3`.
4. Compiles all Python files.
5. Runs the combined extractor.
6. Verifies that the CSV is nonempty and has unique `record_key` values.
7. Verifies required POLB CargoNav and POLA Signal source presence.
8. Commits the changed CSV.
9. Uploads the CSV as a 30-day GitHub Actions artifact.

### Fixed schedule

```yaml
- cron: "0 2 * * *"
```

GitHub cron uses UTC. This fixed schedule runs at:

- 6:00 PM Pacific Standard Time
- 7:00 PM Pacific Daylight Time

The workflow intentionally contains no daylight-saving adjustment.

### Manual workflow inputs

| Input | Default | Behavior |
|---|---|---|
| `dry_run` | `false` | When true, extracts and validates without writing or committing the CSV |
| `sources` | `cargonav,pola_signal` | Allows isolated source testing |

### Required GitHub permission

In the repository, enable:

```text
Settings → Actions → General → Workflow permissions → Read and write permissions
```

The workflow also declares:

```yaml
permissions:
  contents: write
```

If branch protection blocks direct pushes, allow the GitHub Actions bot to bypass the rule or revise the workflow to open a pull request.

## Failure and data-integrity behavior

The production runner is intentionally conservative:

- If any enabled extractor fails, the CSV is not changed.
- If an extractor returns zero records, the run fails.
- If a record does not conform to the canonical schema, the run fails.
- If supplied and recalculated keys disagree, the run fails.
- Identical duplicate records in one run are collapsed.
- Duplicate business keys with conflicting analytical values fail the run.
- The persistent CSV is written to a temporary file and atomically replaced only after validation.

The workflow's artifact step provides a downloadable copy of successful non-dry-run output even after the repository commit step.

## Troubleshooting

### Signal source fails while CargoNav succeeds

Run Signal alone:

```bash
python run_all_extractors.py --sources pola_signal --dry-run
```

Port Optimizer is served through Kong and Imperva. HTTP `403`, challenge pages, or non-JSON responses can indicate that the security layer is treating the runner differently from a browser. Do not copy short-lived browser cookies into GitHub secrets. Review the public endpoint behavior or move execution to an approved Azure-hosted runner if organizational policy permits.

### No CSV is committed

Confirm that:

- `dry_run` is `false`;
- `data/port_operations_daily.csv` was created;
- Actions has read/write repository permission;
- branch protection permits the bot push;
- the data actually changed. If `git diff --cached --quiet` finds no change, no commit is expected.

### Existing v1 CSV is rejected

The combined pipeline uses schema version `2.0`. It should write to:

```text
data/port_operations_daily.csv
```

Do not point the v2 runner at the older `data/cargonav_daily.csv` unless that file has been explicitly migrated to the v2 columns.

### Duplicate-key conflict

A conflict means two normalized records have the same business grain but different analytical values in the same run. Inspect the logged key prefix, source, dataset, date, and metric. Fix the source normalizer or key dimensions rather than choosing a row arbitrarily.

## Power BI connection

After the CSV is placed in an approved cloud location, connect Power BI to the single canonical file and use:

- `record_date` for the primary date relationship;
- `period_start_date` and `period_end_date` for weekly or rolling-period context;
- `port_code`, `source_system`, and `source_dataset` for provenance filters;
- `metric` and `unit` together to prevent incompatible aggregation;
- explicit cargo, dwell, shift, terminal, and mode fields for slicers and legends.

Do not sum records across different `unit` values or across definitions that remain source-specific.

## Future centralized storage

The CSV can later be copied to SharePoint, Azure Blob Storage, ADLS Gen2, or loaded into Azure SQL without changing the source extractors. The recommended pattern is to keep extraction and normalization independent from the final publishing destination.

For SharePoint, prefer Microsoft Graph with an Entra application and `Sites.Selected`, or use Power Automate/Logic Apps as an authenticated M365 bridge. Do not store a Microsoft 365 user password in GitHub.

## Responsible use

The pipeline consumes public-facing operational dashboard data. API structure, availability, and field semantics may change without notice. Use conservative request frequency, retain source attribution, monitor workflow failures, and review source definitions before publishing comparative performance claims.
