import json
import os
import re

import functions_framework
from google.cloud import pubsub_v1

PROJECT_ID = os.environ["PROJECT_ID"]
TOPIC_ID = os.environ["TOPIC_ID"]

# Only these files start the pipeline
VALID_NAME = re.compile(r"^inventory_[A-Za-z0-9\-]+_\d{14}\.csv$")

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)


@functions_framework.cloud_event
def notify_file_arrival(cloud_event):
    data = cloud_event.data
    name = data["name"]

    if not VALID_NAME.match(name):
        print(f"Ignoring file with unexpected name: {name}")
        return

    message = {
        "bucket": data["bucket"],
        "file_name": name,
        "size": data.get("size"),
        "event_time": data.get("timeCreated"),
    }
    future = publisher.publish(
        topic_path,
        json.dumps(message).encode("utf-8"),
        file_type="inventory",
    )
    print(f"Published {name} -> message id {future.result()}")