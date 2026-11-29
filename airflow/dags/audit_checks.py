import os
from datetime import datetime, timezone

from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from google.cloud import bigquery, storage

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
LOCATION = "asia-south1"
INBOUND = f"{PROJECT_ID}-inbound"
AUDIT_LOG = f"{PROJECT_ID}.darkstore_audit.audit_log"
ALERTS = f"{PROJECT_ID}.darkstore_audit.audit_alerts"

STUCK_MINUTES = 30
OLD_FILE_MINUTES = 30


def insert_alert(bq, alert_type, ref_key, file_name, details):
    """Record an alert once. Returns 1 if new, 0 if it was already recorded."""
    sql = f"""
        INSERT INTO `{ALERTS}` (alert_type, ref_key, file_name, details)
        SELECT @t, @k, @f, @d
        FROM (SELECT 1)
        WHERE NOT EXISTS (
          SELECT 1 FROM `{ALERTS}` WHERE alert_type = @t AND ref_key = @k
        )
    """
    config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("t", "STRING", alert_type),
        bigquery.ScalarQueryParameter("k", "STRING", ref_key),
        bigquery.ScalarQueryParameter("f", "STRING", file_name),
        bigquery.ScalarQueryParameter("d", "STRING", (details or "")[:500]),
    ])
    job = bq.query(sql, job_config=config)
    job.result()
    return job.num_dml_affected_rows or 0


@dag(
    dag_id="audit_checks",
    start_date=datetime(2024, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["darkstore", "audit"],
)
def audit_checks():

    @task
    def check_stuck_loads():
        bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)
        config = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("m", "INT64", STUCK_MINUTES)])
        rows = bq.query(
            f"SELECT run_id, file_name, start_ts FROM `{AUDIT_LOG}` "
            "WHERE status = 'LOADING' "
            "AND start_ts < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @m MINUTE)",
            job_config=config).result()
        new = 0
        for r in rows:
            new += insert_alert(bq, "STUCK_LOAD", r.run_id, r.file_name,
                                f"Still LOADING since {r.start_ts}")
        print(f"Stuck loads: {new} new alert(s)")
        return new

    @task
    def check_failed_loads():
        bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)
        rows = bq.query(
            f"SELECT run_id, file_name, error_msg FROM `{AUDIT_LOG}` "
            "WHERE status = 'FAILED' "
            "AND created_ts > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)"
        ).result()
        new = 0
        for r in rows:
            new += insert_alert(bq, "FAILED_LOAD", r.run_id, r.file_name, r.error_msg)
        print(f"Failed loads: {new} new alert(s)")
        return new

    @task
    def check_old_inbound_files():
        bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)
        gcs = storage.Client(project=PROJECT_ID)
        now = datetime.now(timezone.utc)
        new = 0
        for blob in gcs.list_blobs(INBOUND, prefix="inventory_"):
            age_min = (now - blob.time_created).total_seconds() / 60
            if age_min > OLD_FILE_MINUTES:
                new += insert_alert(
                    bq, "OLD_INBOUND_FILE", f"{blob.name}#{blob.generation}",
                    blob.name, f"Waiting in inbound for {int(age_min)} minutes")
        print(f"Old inbound files: {new} new alert(s)")
        return new

    @task
    def report(counts: list):
        total = sum(counts)
        if total:
            raise AirflowException(
                f"{total} new audit alert(s). See darkstore_audit.audit_alerts")
        print("No new problems found")

    report([check_stuck_loads(), check_failed_loads(), check_old_inbound_files()])


audit_checks()