# CargoNav Daily Extractor

This repository collects the public CargoNav Operations Dashboard API once per day, normalizes all endpoints into one long-form CSV, and upserts records using a deterministic business key.

## Files

- `cargonav_extract.py`: extractor, normalizers, retries, validation, and deduplication.
- `.github/workflows/cargonav-daily.yml`: scheduled GitHub Actions workflow.
- `.github/workflows/cargonav-daily-dst.yml`: optional pattern for exactly 6 PM Los Angeles time year-round.
- `data/cargonav_daily.csv`: generated output.

## Deduplication grain

`record_key` is a SHA-256 hash of:

`dataset + record_date + entity + category + metric + attributes_json`

The extraction timestamp is deliberately excluded. Re-running on the same day or receiving an overlapping rolling window updates the existing business-grain record rather than adding another copy. This prevents double counting while preserving distinct terminals, vessels, modes, dwell bands, and metrics on the same date.

Forecast endpoints are also deduplicated by their forecast date and dimensions. This design stores the latest value for each forecast period, not every historical forecast vintage. If forecast-vintage analysis is desired later, include `snapshot_date` in the key for only the three projected-weekly datasets.

## Schedule

The primary workflow uses `0 2 * * *`. GitHub cron is UTC, so the job runs at:

- 6:00 PM Pacific Standard Time
- 7:00 PM Pacific Daylight Time

For exactly 6:00 PM in `America/Los_Angeles` year-round, use the two-cron timezone-gate pattern in `cargonav-daily-dst.yml` and copy the main job steps into it.

## Installation and first run

```bash
python -m pip install -r requirements.txt
python cargonav_extract.py
```

Push the project to GitHub, open **Actions**, select **CargoNav daily extraction**, and use **Run workflow** once. Confirm that `data/cargonav_daily.csv` is committed.

Repository settings must permit Actions to write contents. In GitHub: **Settings > Actions > General > Workflow permissions > Read and write permissions**.

## SharePoint path options

### Recommended Microsoft 365 approach: Azure Logic Apps or Power Automate

Keep GitHub as the extraction and audit layer. After the CSV is committed, use a Power Automate scheduled/cloud flow or Azure Logic App to fetch the GitHub raw file and use SharePoint's **Create file** or **Update file** action. This avoids placing a user password in GitHub and uses a managed Microsoft 365 connection.

### Direct upload from GitHub Actions: Microsoft Graph

Use a Microsoft Entra ID app registration with application permission `Sites.Selected`, grant the app write access only to the target SharePoint site, and store `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET` as GitHub Actions secrets. Upload through Microsoft Graph using the site's drive and item path. Prefer an Entra workload identity federation credential over a long-lived client secret when organizational policy allows it.

### Centralized alternatives

1. **Azure Blob Storage / ADLS Gen2**: best fit for Power BI and durable append-oriented storage. Use OIDC from GitHub Actions and grant `Storage Blob Data Contributor` on one container.
2. **Azure SQL Database**: best when records should be upserted transactionally and queried by multiple tools. Add unique constraints matching `record_key`.
3. **GitHub repository CSV**: simplest pilot and complete version history, but not ideal as the long-term enterprise system of record.

## Security notes

The extractor intentionally does not copy browser cookies, Akamai sensor payloads, ETags, Chrome headers, or Sentry calls. The CargoNav data endpoints shown in the source material use unauthenticated GET requests. Do not commit SharePoint credentials to the repository.
