# Daily Shopify Inventory Snapshots

This repository contains a daily inventory snapshot job by comparing a baseline order-line dataset in BigQuery against the current Shopify order state, writes new snapshots, computes inventory deltas, and optionally publishes CSVs to Google Cloud Storage or sends an email summary.

## What Is Included

- `daily_snapshots.py`: the main job
- `requirements.txt`: Python dependencies
- `Dockerfile`: minimal container image for the job
- `.env.example`: example configuration without secrets
- `location_map.example.json`: placeholder location-name mapping

## What Is Not Included

- real Shopify credentials
- real BigQuery project or dataset names
- real bucket names
- real location IDs or labels
- exported CSVs, spreadsheets, probe payloads, or service-account files


## Requirements

- Python 3.11+
- Shopify Admin API access for the target store
- Google Cloud credentials with access to the BigQuery tables
- Optional:
  - Google Cloud Storage write access for CSV uploads
  - SMTP credentials for email notifications

## Configuration

The job is configured entirely through environment variables.

Required:

- `SHOPIFY_STORE_DOMAIN`
- `SHOPIFY_ACCESS_TOKEN`
- Either:
  - `BASE_TABLE`, `SNAPSHOT_TABLE`, and `DELTA_TABLE`
  - or `BQ_PROJECT_ID` and `BQ_DATASET`

Optional but commonly used:

- `LOCATION_NAME_BY_ID_PATH`: path to a private JSON file containing `{location_id: label}`
- `LOCATION_NAME_BY_ID_JSON`: inline JSON alternative to the file-based map
- `CSV_BUCKET`: GCS bucket for uploaded CSV outputs
- `EMAIL_*`: SMTP settings for email delivery

Example location map:

```json
{
  "12345678901": "000 - Main Store",
  "12345678902": "001 - Outlet"
}
```

## Local Setup

1. Create a virtual environment and install dependencies.
2. Populate environment variables from `.env.example`.
3. If you want human-readable location labels in outputs, create a private `location_map.json` based on `location_map.example.json` and point `LOCATION_NAME_BY_ID_PATH` at it.
4. Ensure Google credentials are available to the `google-cloud-bigquery` and `google-cloud-storage` clients.

Install dependencies:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run the job:

```bash
python daily_snapshots.py
```

## Docker

Build:

```bash
docker build -t daily-shopify-snapshots .
```

Run:

```bash
docker run --rm --env-file .env daily-shopify-snapshots
```

If you use file-based credentials or a file-based location map, mount them into the container and update the environment variables to point at the mounted paths.

## How It Works

1. Query recent order IDs from the baseline BigQuery table.
2. Load the latest stored snapshot for each order, or synthesize a baseline snapshot when none exists yet.
3. Fetch the live Shopify order, fulfillment orders, and fulfillments.
4. Resolve each line item to a UPC-first identity, with SKU fallback warnings when UPC data is unavailable.
5. Compare the previous and current inventory bags to compute quantity deltas by item and location.
6. Write updated snapshots and delta metadata to BigQuery.
7. Generate CSV outputs, optionally upload them to GCS, and optionally send an email summary.

## Operational Notes

- Pickup orders can ignore location-only transfers when the item quantities have not changed.
- Missing UPCs are surfaced as warning rows so manual review is still possible.
- Snapshot and delta writes are designed to be non-blocking for the rest of the job.

