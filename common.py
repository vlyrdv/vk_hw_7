import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parent
BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
DECISION_GROUP = os.getenv("DECISION_GROUP", "hw7-decision")
SINK_GROUP = os.getenv("SINK_GROUP", "hw7-iceberg")


def configure_logging():
    logging.Formatter.converter = time.gmtime
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)sZ %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def validator(topic):
    schema = json.loads((ROOT / "schemas" / f"{topic}.json").read_text())
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def read_jsonl(path):
    with path.open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def make_consumer(topic, group):
    client = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "session.timeout.ms": 10000,
    })
    client.subscribe([topic])
    return client


def poll(client):
    message = client.poll(1.0)
    if message is not None and message.error():
        raise KafkaException(message.error())
    return message


def commit(client, message):
    for partition in client.commit(message=message, asynchronous=False):
        if partition.error:
            raise KafkaException(partition.error)


def make_producer():
    return Producer({
        "bootstrap.servers": BROKER,
        "enable.idempotence": True,
        "acks": "all",
        "delivery.timeout.ms": 30000,
    })


def send(client, topic, value):
    deliveries = []
    client.produce(
        topic,
        key=str(value["vacancy_id"]),
        value=json.dumps(value, ensure_ascii=False).encode(),
        on_delivery=lambda error, message: deliveries.append((error, message)),
    )
    if client.flush(35) or len(deliveries) != 1:
        raise TimeoutError(f"Delivery to {topic} was not confirmed")
    error, message = deliveries[0]
    if error:
        raise KafkaException(error)
    return message.offset()
