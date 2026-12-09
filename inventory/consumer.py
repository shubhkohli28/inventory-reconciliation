import argparse
import os

import psycopg
from confluent_kafka import Consumer, KafkaException

from inventory.events import Order, Receipt, Shipment, parse_event
from inventory.store import apply_movement, prepare_demo, reconcile_count, record_order

LOCAL_DATABASE_URL = "postgresql://inventory:inventory-local@127.0.0.1:15432/inventory"


def main() -> None:
    parser = argparse.ArgumentParser(description="Apply shipments and reconcile warehouse counts.")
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

                event = parse_event(message.value())
                if isinstance(event, (Shipment, Receipt)):
                    result = apply_movement(db, event)
                    action = "Applied" if result.applied else "Skipped duplicate"
                    summary = f"{action} {event.event_id} | stock={result.stock}"
                    if result.reconciled_counts:
                        summary += f" reconciled_counts={result.reconciled_counts}"
                elif isinstance(event, Order):
                    action = "Recorded order" if record_order(db, event) else "Skipped duplicate order"
                    summary = f"{action} {event.order_id}"
                else:
                    count = reconcile_count(db, event)
                    action = "Recorded count" if count.recorded else "Skipped duplicate count"
                    if count.expected_stock is None:
                        summary = f"{action} {event.event_id} | pending through sequence={event.shipment_watermark}"
                    else:
                        summary = (
                            f"{action} {event.event_id} | expected={count.expected_stock} "
                            f"counted={count.counted_stock} variance={count.variance}"
                        )

                # Commit the offset only after the database transaction succeeds.
                offsets = consumer.commit(message=message, asynchronous=False)
                for offset in offsets:
                    if offset.error:
                        raise KafkaException(offset.error)
                print(summary, flush=True)
                if remaining is not None:
                    remaining -= 1
        finally:
            consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
