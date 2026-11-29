# Dark Store Inventory Monitor

An event-driven data pipeline on Google Cloud that ingests inventory files from quick-commerce dark stores, validates them, keeps a current and a historical view of stock, and shows which products are about to run out or expire.

> **The data is simulated.** A small Python script generates the files. The point of the project is the pipeline design, not real retail figures.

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
| Storage | Cloud Storage (inbound, processed, failed, config buckets) |
| Event trigger | Cloud Functions (2nd gen) |
| Messaging | Pub/Sub |
| Orchestration | Apache Airflow 2.10, run locally in Docker |
| Warehouse | BigQuery |
| Dashboard | Looker Studio |
| Language | Python 3.11, SQL |

## How it works

1. A file named `inventory_<STORE>_<14-digit timestamp>.csv` lands in the inbound bucket.
2. A Cloud Function checks the file name and publishes a message to a Pub/Sub topic.
3. The `listen_file_arrival` DAG checks the topic every 2 minutes and starts `ingest_inventory` for each new file. A message is acknowledged only after the run is created, so a failure causes a retry and not a lost file.
4. `ingest_inventory` validates every row. Good rows go to `stg_inventory`, bad rows go to `rejected_rows` with a reason, and the result is written to