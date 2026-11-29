import csv
import io
import json
import os
from datetime import datetime, timezone
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import get_current_context
from google.cloud import bigquery, storage

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
LOCATION = "asia-south1"
INBOUND = f"{PROJECT_ID}-inbound"
PROCESSED = f"{PROJECT_ID}-processed"
FAILED = f"{PROJECT_ID}-failed"
STG_TABLE = f"{PROJECT_ID}.darkstore_stg.stg_inventory"
AUDIT_TABLE = f"{PROJECT_ID}.darkstore_audit.audit_log"
REJECT_TABLE = f"{PROJECT_ID}.darkstore_audit.rejected_rows"

COLUMNS = ["store_id", "product_id", "category", "stock_qty",
           "reorder_level", "expiry_date", "snapshot_ts"]


def validate(row):
    """Return a reject reason, or None if the row is fine."""
    if not row["store_id"]:
        return "missing store_id"
    if not row["product_id"]:
        return "missing product_id"
    for col in ("stock_qty", "reorder_level"):
        try:
            value = int(row[col])
        except ValueError:
            return f"{col} is not a number"
        if value < 0:
            return f"negative {col}"
    if row["expiry_date"]:
        try:
            datetime.strptime(row["expiry_date"], "%Y-%m-%d")
        except ValueError:
            return "invalid expiry_date"
    try:
        datetime.strptime(row["snapshot_ts"], "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return "invalid snapshot_ts"
    return None


def run_dml(bq, sql, params):
    config = bigquery.QueryJobConfig(query_parameters=params)
    bq.query(sql, job_config=config).result()


def move_file(gcs, name, target_bucket):
    source = gcs.bucket(INBOUND)
    blob = source.blob(name)
    source.copy_blob(blob, gcs.bucket(target_bucket), name)
    blob.delete()


@dag(
    dag_id="ingest_inventory",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["darkstore", "ingest"],
)
def ingest_inventory():

    @task
    def pick_file():
        conf = get_current_context()["dag_run"].conf or {}
        if conf.get("file_name"):
            return conf["file_name"]
        gcs = storage.Client(project=PROJECT_ID)
        names = sorted(
            b.name for b in gcs.list_blobs(INBOUND, prefix="inventory_")
            if b.name.endswith(".csv")
        )
        if not names:
            raise AirflowSkipException("No inventory files in the inbound bucket")
        return names[0]

    @task
    def process_file(file_name: str):
        run_id = get_current_context()["run_id"]
        bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)
        gcs = storage.Client(project=PROJECT_ID)
        now = datetime.now(timezone.utc).isoformat()

        run_dml(
            bq,
            f"INSERT INTO `{AUDIT_TABLE}` (run_id, dag_id, file_name, file_type, status, start_ts) "
            "VALUES (@run_id, 'ingest_inventory', @file_name, 'inventory', 'LOADING', CURRENT_TIMESTAMP())",
            [bigquery.ScalarQueryParameter("run_id", "STRING", run_id),
             bigquery.ScalarQueryParameter("file_name", "STRING", file_name)],
        )

        rows_read = rows_loaded = rows_rejected = 0
        status, error = "SUCCESS", None
        try:
            text = gcs.bucket(INBOUND).blob(file_name).download_as_text()
            reader = csv.DictReader(io.StringIO(text))
            if reader.fieldnames != COLUMNS:
                raise ValueError(f"Unexpected columns: {reader.fieldnames}")

            good, bad = [], []
            for number, raw in enumerate(reader, start=1):
                rows_read += 1
                row = {c: (raw.get(c) or "").strip() for c in COLUMNS}
                reason = validate(row)
                if reason:
                    bad.append({"run_id": run_id, "file_name": file_name,
                                "row_number": number, "raw_row": json.dumps(row),
                                "reject_reason": reason, "created_ts": now})
                else:
                    good.append({**row, "run_id": run_id,
                                 "file_name": file_name, "load_ts": now})

            if good:
                config = bigquery.LoadJobConfig(
                    schema=bq.get_table(STG_TABLE).schema,
                    write_disposition="WRITE_TRUNCATE",
                )
                bq.load_table_from_json(good, STG_TABLE, job_config=config).result()
            else:
                bq.query(f"TRUNCATE TABLE `{STG_TABLE}`").result()

            if bad:
                config = bigquery.LoadJobConfig(
                    schema=bq.get_table(REJECT_TABLE).schema,
                    write_disposition="WRITE_APPEND",
                )
                bq.load_table_from_json(bad, REJECT_TABLE, job_config=config).result()

            rows_loaded, rows_rejected = len(good), len(bad)
        except Exception as exc:
            status, error = "FAILED", str(exc)[:1000]

        run_dml(
            bq,
            f"UPDATE `{AUDIT_TABLE}` SET status=@status, rows_read=@rows_read, "
            "rows_loaded=@rows_loaded, rows_rejected=@rows_rejected, "
            "end_ts=CURRENT_TIMESTAMP(), error_msg=@error WHERE run_id=@run_id",
            [bigquery.ScalarQueryParameter("status", "STRING", status),
             bigquery.ScalarQueryParameter("rows_read", "INT64", rows_read),
             bigquery.ScalarQueryParameter("rows_loaded", "INT64", rows_loaded),
             bigquery.ScalarQueryParameter("rows_rejected", "INT64", rows_rejected),
             bigquery.ScalarQueryParameter("error", "STRING", error),
             bigquery.ScalarQueryParameter("run_id", "STRING", run_id)],
        )

        move_file(gcs, file_name, PROCESSED if status == "SUCCESS" else FAILED)

        if status == "FAILED":
            raise RuntimeError(f"Load failed for {file_name}: {error}")
        print(f"{file_name}: read={rows_read} loaded={rows_loaded} rejected={rows_rejected}")

    
    loaded = process_file(pick_file())

    trigger_transform = TriggerDagRunOperator(
        task_id="trigger_transform",
        trigger_dag_id="transform_inventory",
        trigger_run_id="transform__{{ run_id }}",
        wait_for_completion=True,
        poke_interval=5,
    )
    loaded >> trigger_transform


ingest_inventory()