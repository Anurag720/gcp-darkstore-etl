import json
import os
from datetime import datetime, timezone

from airflow.api.common.trigger_dag import trigger_dag
from airflow.decorators import dag, task
from google.api_core.exceptions import DeadlineExceeded
from google.cloud import pubsub_v1, storage

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
SUBSCRIPTION = "file-arrival-sub"
INBOUND = f"{PROJECT_ID}-inbound"
MAX_MESSAGES = 10


@dag(
    dag_id="listen_file_arrival",
    start_date=datetime(2024, 1, 1),
    schedule="*/2 * * * *",   # every 2 minutes
    catchup=False,
    max_active_runs=1,
    tags=["darkstore", "listener"],
)
def listen_file_arrival():

    @task
    def pull_and_trigger():
        sub = pubsub_v1.SubscriberClient()
        path = sub.subscription_path(PROJECT_ID, SUBSCRIPTION)
        gcs = storage.Client(project=PROJECT_ID)

        try:
            response = sub.pull(
                request={"subscription": path, "max_messages": MAX_MESSAGES},
                timeout=20,
            )
        except DeadlineExceeded:
            print("No messages waiting")
            return

        ack_ids, seen, triggered = [], set(), 0
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

        for received in response.received_messages:
            try:
                payload = json.loads(received.message.data.decode("utf-8"))
                file_name = payload["file_name"]
            except Exception as exc:
                print(f"Dropping unreadable message: {exc}")
                ack_ids.append(received.ack_id)
                continue

            if file_name in seen or not gcs.bucket(INBOUND).blob(file_name).exists():
                print(f"Skipping {file_name}: duplicate or no longer in inbound")
                ack_ids.append(received.ack_id)
                continue

            try:
                trigger_dag(
                    dag_id="ingest_inventory",
                    run_id=f"pubsub__{file_name}__{stamp}",
                    conf={"file_name": file_name},
                    replace_microseconds=False,
                )
                seen.add(file_name)
                triggered += 1
                ack_ids.append(received.ack_id)
                print(f"Triggered ingest_inventory for {file_name}")
            except Exception as exc:
                print(f"Could not trigger for {file_name}: {exc} (will retry later)")

        if ack_ids:
            sub.acknowledge(request={"subscription": path, "ack_ids": ack_ids})
        print(f"Messages: {len(response.received_messages)}, triggered: {triggered}")

    pull_and_trigger()


listen_file_arrival()