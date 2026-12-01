# Dark Store Inventory Monitor

An event-driven data pipeline on Google Cloud that ingests inventory files from quick-commerce dark stores, validates them, keeps a current and a historical view of stock, and shows which products are about to run out or expire.

It uses patterns found in production pipelines (event-driven ingestion, idempotent loads, audit logging, a rejects table) and can be built entirely on a **free Google Cloud account**.

> **The data is simulated.** A small Python script generates the files. The point of the project is the pipeline design, not real retail figures. See [Next steps](#next-steps) for how to swap in real data from an API.

## The problem

A dark store (the small warehouse behind apps like Blinkit or Zepto) lives on its stock levels. An empty shelf is a lost sale, and expired fresh food is wasted money. Each store sends inventory snapshots all day, and files arrive with bad rows, duplicates and late deliveries. This pipeline answers one question:

**Which products at which stores are out of stock, running low or close to expiry, and how much should be reordered?**

## Architecture

```mermaid
flowchart LR
    A[Inventory CSV] --> B[(Inbound bucket)]
    B --> C[Cloud Function]
    C --> D[[Pub/Sub topic]]
    D --> E[Airflow: listen_file_arrival]
    E --> F[Airflow: ingest_inventory]
    F -->|good rows| G[(stg_inventory)]
    F -->|bad rows| H[(rejected_rows)]
    F -->|status| I[(audit_log)]
    F -->|success| J[(Processed bucket)]
    F -->|failure| K[(Failed bucket)]
    F --> L[Airflow: transform_inventory]
    G --> L
    L --> M[(curr_inventory)]
    L --> N[(hist_inventory)]
    M --> O[Views: stockout, expiry, store summary]
    O --> P[Looker Studio dashboard]
    Q[Airflow: audit_checks] --> R[(audit_alerts)]
    I --> Q
```

## Tech stack

| Layer | Tool |
|---|---|
| Storage | Cloud Storage (inbound, processed, failed buckets) |
| Event trigger | Cloud Functions (2nd gen) |
| Messaging | Pub/Sub |
| Orchestration | Apache Airflow 2.10, run locally in Docker |
| Warehouse | BigQuery |
| Dashboard | Looker Studio |
| Language | Python 3.11, SQL |
| Tests | pytest |

## How it works

1. A file named `inventory_<STORE>_<14-digit timestamp>.csv` lands in the inbound bucket.
2. A Cloud Function checks the file name and publishes a message to a Pub/Sub topic.
3. The `listen_file_arrival` DAG pulls the topic every 2 minutes and starts `ingest_inventory` for each new file. A message is acknowledged only after the run is created, so a failure causes a retry and not a lost file.
4. `ingest_inventory` validates every row. Good rows go to `stg_inventory`, bad rows go to `rejected_rows` with a reason, and the result is written to `audit_log`. The file then moves to the processed bucket, or to the failed bucket if loading broke.
5. `transform_inventory` runs next and updates `curr_inventory` and `hist_inventory`.
6. `audit_checks` runs every 15 minutes and records stuck loads, failed loads and files waiting too long in inbound.

## Production-style design

| Practice | How it is done here |
|---|---|
| Event-driven ingestion | An upload triggers the whole chain, with no manual step |
| Decoupled trigger | Pub/Sub sits between the cloud trigger and Airflow, so messages wait if Airflow is down |
| At-least-once delivery | A message is acknowledged only after the pipeline run exists |
| Idempotent loads | `hist_inventory` is loaded with a `MERGE` that inserts only unseen snapshots, so the same file twice creates no duplicates |
| Late data handling | `curr_inventory` updates a row only when the incoming snapshot is newer than the stored one |
| Data quality | Row-level validation, with a rejects table that keeps the reason for every bad row |
| Auditability | Every load writes a `LOADING` row first and a final status afterwards |
| Failure visibility | Failed files move to their own bucket, and `audit_checks` records stuck loads and old files |
| Cost-aware storage | `hist_inventory` is partitioned by date and clustered by store and product |
| Least privilege | Airflow acts as a limited service account, with no key files in the repository |
| Tests | pytest covers the validation rules and the data generator |

## Data model

| Table | Dataset | Purpose |
|---|---|---|
| `stg_inventory` | darkstore_stg | Rows of the latest file, replaced on every load |
| `curr_inventory` | darkstore_core | Latest stock per store and product, loaded with `MERGE` |
| `hist_inventory` | darkstore_core | Every snapshot ever received |
| `audit_log` | darkstore_audit | One row per file load with status and row counts |
| `rejected_rows` | darkstore_audit | Rows that failed validation, with the reason |
| `audit_alerts` | darkstore_audit | Problems found by the audit DAG, recorded once each |
| `v_stockout_risk` | darkstore_core | View: out-of-stock and low items, with a suggested reorder quantity |
| `v_expiry_risk` | darkstore_core | View: items expired or expiring within 2 days |
| `v_store_summary` | darkstore_core | View: one row per store with risk counts |

## Data quality rules

A row is rejected when it has a missing `store_id` or `product_id`, a `stock_qty` or `reorder_level` that is not a whole number or is negative, an `expiry_date` that is not a valid `YYYY-MM-DD` date, or an invalid `snapshot_ts`. A file whose columns do not match the agreed layout fails as a whole and moves to the failed bucket.

## Dashboard

![Dashboard](docs/dashboard.png)

## Project structure

```
airflow/dags/        listen_file_arrival, ingest_inventory, transform_inventory, audit_checks
airflow/include/     row validation rules
cloud_function/      file-arrival notifier
sql/ddl/             table definitions
sql/transform/       MERGE statements for curr and hist
sql/views/           business views
docker/              local Airflow (docker-compose)
data/                sample data generator
tests/               pytest tests
docs/                dashboard screenshot
```

## Build it on a free account

This project is designed to run on a Google Cloud **free trial account**. Airflow runs locally in Docker, which avoids Cloud Composer (billed hourly), and the files are small, so usage stays far below the free monthly limits for BigQuery, Cloud Storage and Pub/Sub. Check Google's current free tier limits, set a budget alert first, and note that the free trial credit expires after 90 days.

You need a Google Cloud account, Docker Desktop, Python 3.10 or newer, Git and the gcloud CLI. The SQL files and DAGs contain the project ID `darkstore-monitor`, so replace it with your own project ID first.

1. Create a GCP project, set a budget alert, and enable the Storage, BigQuery, Pub/Sub, Cloud Functions, Cloud Build, Cloud Run, Eventarc and Artifact Registry APIs.
2. Create three buckets named `<project>-inbound`, `-processed` and `-failed` in one region (this project used `asia-south1`).
3. Create the BigQuery datasets `darkstore_stg`, `darkstore_core` and `darkstore_audit`, then run the files in `sql/ddl/` and `sql/views/`.
4. Create the Pub/Sub topic `file-arrival` and the subscription `file-arrival-sub`.
5. Create a service account `airflow-sa` with Storage Object Admin, BigQuery Data Editor, BigQuery Job User, Pub/Sub Subscriber and Pub/Sub Viewer. Run `gcloud auth application-default login --impersonate-service-account=<sa email>` and copy the resulting file to `secrets/adc.json`.
6. Deploy the function:
   ```powershell
   gcloud functions deploy file-arrival-notifier --gen2 --runtime=python311 --region=<region> --source=cloud_function --entry-point=notify_file_arrival --trigger-bucket="<project>-inbound" --set-env-vars="PROJECT_ID=<project>,TOPIC_ID=file-arrival"
   ```
7. Start Airflow with `docker compose up -d` in the `docker` folder, create a user, and switch on all four DAGs.
8. Generate and upload a file:
   ```powershell
   python data\generate_inventory.py
   gcloud storage cp data\sample\<file>.csv gs://<project>-inbound/
   ```

### Setup gotchas

- **Service account keys may be blocked** by an organization policy (`iam.disableServiceAccountKeyCreation`). That is why this project uses impersonation instead of a key file.
- **Google-managed service accounts may not exist yet.** The Cloud Storage service account and the Eventarc service agent must exist and have the Pub/Sub publisher and Eventarc service agent roles before a bucket-triggered function can deploy.
- IAM changes can take a minute or two to apply, so wait before retrying a failed deploy.

## Tests

```powershell
pip install pytest
python -m pytest -v
```

17 tests cover the row validation rules and check that the data generator and the validation rules agree with each other. The SQL, the views and the DAGs are checked with the manual test case below.

## Manual test case

This file has 12 rows: 7 valid and 5 invalid. Upload it as `inventory_MANUALTEST_20261129180000.csv` and the results below can be checked by hand.

```csv
store_id,product_id,category,stock_qty,reorder_level,expiry_date,snapshot_ts
MANUALTEST,M001,dairy,0,20,2026-12-10,2026-11-29 17:30:00
MANUALTEST,M002,bakery,5,20,2026-12-01,2026-11-29 17:30:00
MANUALTEST,M003,snacks,15,20,2027-01-15,2026-11-29 17:30:00
MANUALTEST,M004,staples,100,20,2027-06-01,2026-11-29 17:30:00
MANUALTEST,M005,electronics,50,10,,2026-11-29 17:30:00
MANUALTEST,M006,fruits_veg,8,10,2026-11-27,2026-11-29 17:30:00
MANUALTEST,M007,dairy,30,10,2026-11-29,2026-11-29 17:30:00
,M008,dairy,10,10,2026-12-10,2026-11-29 17:30:00
MANUALTEST,,dairy,10,10,2026-12-10,2026-11-29 17:30:00
MANUALTEST,M010,dairy,abc,10,2026-12-10,2026-11-29 17:30:00
MANUALTEST,M011,dairy,-5,10,2026-12-10,2026-11-29 17:30:00
MANUALTEST,M012,dairy,10,10,31-02-2026,2026-11-29 17:30:00
```

| Check | Expected result |
|---|---|
| `audit_log` | SUCCESS, 12 read, 7 loaded, 5 rejected |
| `rejected_rows` | rows 8 to 12, with reasons: missing store_id, missing product_id, not a number, negative, invalid expiry_date |
| `curr_inventory` | the 7 valid rows, with M005's empty expiry stored as NULL |
| `v_stockout_risk` | M001 out of stock (reorder 40), M002 critical (35), M003 low (25), M006 low (12) |
| `v_expiry_risk` (checked on 2026-11-29) | M002 expires in 2 days, M006 expired, M007 expires today |
| `v_store_summary` | 7 tracked, 1 out of stock, 3 low, 3 expiring, 57.1% at risk |

The expiry results depend on the date the test is run, so the dates above are only valid on 2026-11-29.

## Not production yet

This is a production-style project, not a production system.

| Gap | What production would use |
|---|---|
| Airflow runs on a laptop, so the listener and audit DAGs only run while Docker is up | Managed Airflow (Cloud Composer) or Kubernetes |
| Staging holds one file at a time, so files are processed one after another | Per-run staging tables, so files can run in parallel |
| Resources were created by hand with commands | Infrastructure as code (Terraform) and separate dev and prod environments |
| Alerts are written to a table and shown as a red Airflow run | Email or Slack notifications and monitoring |
| No continuous integration | Tests run automatically on every commit |
| Messages that can never be processed are retried | A dead-letter queue |
| Tiny simulated files | Real volumes, schema changes and retention rules |

The data generator also makes about half of all products out of stock, which is not realistic. It makes the dashboard busy, not accurate.

## Next steps

- **Use real data from an API.** Add a small DAG that calls a public data API, writes the response as a CSV named `inventory_<STORE>_<timestamp>.csv` into the inbound bucket, and lets the existing pipeline do the rest. Nothing downstream changes, because the pipeline only cares about the file layout and not where the file comes from.
- Add a second data source, such as orders and delivery times, with its own schema and ingest DAG.
- Move schemas and SQL into a config bucket, so a new file type needs a config entry and not a new DAG.
- Add Terraform and run the tests on every commit with GitHub Actions.

## Cost

To remove everything, delete the project with `gcloud projects delete <project-id>`. That also removes the buckets, the function and the container images that Google created automatically.

## Author

ANURAG