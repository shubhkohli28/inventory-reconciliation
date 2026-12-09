import argparse
import json
import os
from collections.abc import Callable

import psycopg
from confluent_kafka import KafkaException, Producer
from psycopg import Connection
from psycopg.types.json import Jsonb

from inventory.store import LOCAL_DATABASE_URL, prepare_demo


def lock_archive(db: Connection) -> None:
    # The journal ID order must match committed state transitions.
    db.execute("SELECT pg_advisory_xact_lock(48266925, 1)")


def archive_event(db: Connection, record: dict) -> None:
    db.execute("""
        INSERT INTO outbox (event_kind, event_id, payload)
        VALUES (%s, %s, %s) ON CONFLICT (event_kind, event_id) DO NOTHING
    """, (record["event_type"], record["event_id"], Jsonb(record)))


def publish_next(db: Connection, send: Callable[[str, dict], None]) -> bool:
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(48266925, 2)")
        row = db.execute("""
            SELECT id, event_id, payload FROM outbox WHERE published_at IS NULL
            ORDER BY id LIMIT 1 FOR UPDATE
        """).fetchone()
        if row is None:
            return False
        outbox_id, event_id, payload = row
        send(event_id, payload)
        db.execute("UPDATE outbox SET published_at = now() WHERE id = %s", (outbox_id,))
        return True


def kafka_sender(topic: str, bootstrap: str) -> Callable[[str, dict], None]:
    producer = Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,
        "message.timeout.ms": 10000,
    })

    def send(event_id: str, payload: dict) -> None:
        errors = []
        producer.produce(
            topic, key=event_id, value=json.dumps(payload), partition=0,
            on_delivery=lambda error, _message: errors.append(error),
        )
        if producer.flush(12) or not errors:
            raise TimeoutError("Kafka did not acknowledge the outbox event")
        if errors[0] is not None:
            raise KafkaException(errors[0])

    return send


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish recorded inventory events to the replay topic.")
    parser.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    topic = os.environ["KAFKA_REPLAY_TOPIC"]
    if topic == os.getenv("KAFKA_TOPIC", "inventory.events"):
        parser.error("The replay topic must differ from the input topic")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")

    with psycopg.connect(os.getenv("DATABASE_URL", LOCAL_DATABASE_URL), autocommit=True) as db:
        prepare_demo(db)
        send = kafka_sender(topic, bootstrap)
        published = 0
        while published < args.limit and publish_next(db, send):
            published += 1
        print(f"Published {published} events to {topic}")


if __name__ == "__main__":
    main()
