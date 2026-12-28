"""Publish newline-delimited JSON inventory events, keyed by warehouse and SKU."""

import os
import sys

from confluent_kafka import KafkaException, Producer

from inventory.events import item_key, parse_event


def publish(producer, topic, records):
    errors = []

    def delivered(error, message):
        if error:
            errors.append(error)

    for payload in records:
        event = parse_event(payload)
        key = item_key(event.warehouse_id, event.sku)
        while True:
            try:
                producer.produce(topic, key=key, value=payload, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        if errors:
            raise KafkaException(errors[0])
    if producer.flush(60):
        raise TimeoutError("Unconfirmed inventory records")
    if errors:
        raise KafkaException(errors[0])


if __name__ == "__main__":
    publish(
        Producer(
            {
                "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"),
                "enable.idempotence": True,
            }
        ),
        os.getenv("KAFKA_TOPIC", "inventory.events"),
        sys.stdin.buffer,
    )
