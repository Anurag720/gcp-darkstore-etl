import os
from datetime import datetime

from airflow.decorators import dag, task

PROJECT_ID = os.environ["GCP_PROJECT_ID"]


@dag(
    dag_id="test_gcp_connection",
    start_date=datetime(2024, 1, 1),
    schedule=None,      # runs only when we trigger it
    catchup=False,
    tags=["test"],
)
def test_gcp_connection():

    @task
    def check_storage():
        from google.cloud import storage
        client = storage.Client(project=PROJECT_ID)
        bucket = client.bucket(f"{PROJECT_ID}-inbound")
        files = list(bucket.list_blobs(max_results=5))
        print(f"Storage OK: inbound bucket reachable, {len(files)} file(s) found")

    @task
    def check_bigquery():
        from google.cloud import bigquery
        client = bigquery.Client(project=PROJECT_ID)
        datasets = [d.dataset_id for d in client.list_datasets()]
        print("BigQuery datasets:", datasets)
        result = list(client.query("SELECT 1 AS ok").result())
        print("BigQuery query OK:", result[0].ok)

    @task
    def check_pubsub():
        from google.cloud import pubsub_v1
        sub = pubsub_v1.SubscriberClient()
        path = sub.subscription_path(PROJECT_ID, "file-arrival-sub")
        print("Pub/Sub OK:", sub.get_subscription(request={"subscription": path}).name)

    check_storage() >> check_bigquery() >> check_pubsub()


test_gcp_connection()