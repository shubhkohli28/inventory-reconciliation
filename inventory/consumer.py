import argparse
import os

import psycopg
from confluent_kafka import Consumer, KafkaException

from inventory.events import Shipment
from inventory.store import apply_shipment, prepare_demo

LOCAL_DATABASE_URL = "postgresql://inventory:inventory-local@127.0.0.1:15432/inventory"


def main() -> None:
    parser = argparse.ArgumentParser(description="Apply shipment events to the inventory ledger.")
    parser.add_argument("--group", default="inventory-reconciliation")
    parser.add_argument("--max-messages", type=int)
    args = parser.parse_args()
    if args.max_messages is not None and args.max_messages < 1:
        parser.error("--max-messages must be positive")

    with psycopg.connect(os.getenv("DATABASE_URL", LOCAL_DATABASE_URL), autocommit=True) as db:
        prepare_demo(db)
        consumer = Consumer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"),
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        try:
            consumer.subscribe([os.getenv("KAFKA_TOPIC", "inventory.events")])
            remaining = args.max_messages
            while remaining is None or remaining > 0:
                message = consumer.poll(1 if remaining is None else 20)
                if message is None:
                    if remaining is not None:
                        raise TimeoutError(f"Timed out waiting for {remaining} more event(s)")
                    continue
                if message.error():
                    raise KafkaException(message.error())

                shipment = Shipment.from_json(message.value())
                result = apply_shipment(db, shipment)

                # A restart between the two commits may replay the shipment.
                # The database event ID prevents a second stock deduction.
                offsets = consumer.commit(message=message, asynchronous=False)
                for offset in offsets:
                    if offset.error:
                        raise KafkaException(offset.error)
                action = "Applied" if result.applied else "Skipped duplicate"
                print(f"{action} {shipment.event_id} | stock={result.stock}", flush=True)
                if remaining is not None:
                    remaining -= 1
        finally:
            consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
