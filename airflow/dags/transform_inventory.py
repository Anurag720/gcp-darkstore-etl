import os
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from google.cloud import bigquery

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
LOCATION = "asia-south1"
SQL_DIR = Path("/opt/airflow/sql/transform")
STG_TABLE = f"{PROJECT_ID}.darkstore_stg.stg_inventory"


def run_sql_file(filename: str) -> int:
    bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)
    job = bq.query((SQL_DIR / filename).read_text())
    job.result()
    return job.num_dml_affected_rows or 0


@dag(
    dag_id="transform_inventory",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["darkstore", "transform"],
)
def transform_inventory():

    @task
    def check_staging():
        bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)
        n = list(bq.query(f"SELECT COUNT(*) AS n FROM `{STG_TABLE}`").result())[0].n
        if n == 0:
            raise AirflowSkipException("stg_inventory is empty, nothing to transform")
        print(f"stg_inventory has {n} rows")
        return n

    @task
    def load_curr():
        print("curr_inventory rows inserted/updated:", run_sql_file("load_curr_merge.sql"))

    @task
    def load_hist():
        print("hist_inventory rows inserted:", run_sql_file("load_hist_append.sql"))

    check_staging() >> load_curr() >> load_hist()


transform_inventory()