import json
import os

from flask import Flask, request

from google.cloud import pubsub_v1

PROJECT_ID = os.environ["PROJECT_ID"]
TOPIC_ID = os.environ["PUBSUB_TOPIC"]

publisher = pubsub_v1.PublisherClient()

topic_path = publisher.topic_path(
    PROJECT_ID,
    TOPIC_ID
)

app = Flask(__name__)


@app.post("/")
def publish():

    event = request.get_json(force=True)

    message = {
        "bucket": event.get("bucket"),
        "name": event.get("name"),
        "generation": event.get("generation"),
        "metageneration": event.get("metageneration"),
        "timeCreated": event.get("timeCreated"),
        "updated": event.get("updated"),
    }

    publisher.publish(
        topic_path,
        json.dumps(message).encode("utf-8")
    )

    return (
        {
            "status": "published",
            "object": message["name"]
        },
        200,
    )


@app.get("/")
def health():

    return {
        "status": "ok"
    }
