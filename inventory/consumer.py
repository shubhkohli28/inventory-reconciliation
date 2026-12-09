import argparse
import json
import math
import os
import time
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, KafkaException

from inventory.events import Order, Receipt, Shipment, WarehouseCount, parse_event
from inventory.outbox import archive_event, lock_archive
from inventory.review import replay_correction
from inventory.store import LOCAL_DATABASE_URL, apply_movement, prepare_demo, reconcile_count, record_order


def process_event(db, payload: bytes, *, rebuild: bool = False) -> str:
    record = json.loads(payload)
    with db.transaction():
        if isinstance(record, dict) and record.get("event_type") == "correction_approved":
            if not rebuild:
                raise ValueError("Approved corrections may only be read from the trusted replay topic")
            replay_correction(db, record)
            return f"Replayed correction {record['count_event_id']} | stock={record['applied_stock']}"

        event = parse_event(payload)
        if not rebuild:
            lock_archive(db)
        summary = apply_event(db, event)
        if isinstance(event, WarehouseCount):
            if rebuild:
                db.execute(
                    "UPDATE warehouse_counts SET recorded_at = %s WHERE event_id = %s",
                    (record["recorded_at"], event.event_id),
                )
            else:
                recorded_at = db.execute(
                    "SELECT recorded_at FROM warehouse_counts WHERE event_id = %s",
                    (event.event_id,),
                ).fetchone()[0]
                record["recorded_at"] = recorded_at.isoformat()
        if not rebuild:
            archive_event(db, record)
        return summary


def apply_event(db, event) -> str:
    if isinstance(event, (Shipment, Receipt)):
        result = apply_movement(db, event)
        action = "Pending" if result.pending else "Applied" if result.applied else "Skipped duplicate"
        summary = f"{action} {event.event_id} | stock={result.stock}"
        if result.reconciled_counts:
            summary += f" reconciled_counts={result.reconciled_counts}"
        return summary
    if isinstance(event, Order):
        action = "Recorded order" if record_order(db, event) else "Skipped duplicate order"
        return f"{action} {event.order_id}"

    count = reconcile_count(db, event)
    action = "Recorded count" if count.recorded else "Skipped duplicate count"
    if count.expected_stock is None:
        return f"{action} {event.event_id} | pending through sequence={event.shipment_watermark}"
    return (
        f"{action} {event.event_id} | expected={count.expected_stock} "
        f"counted={count.counted_stock} variance={count.variance}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Apply shipments and reconcile warehouse counts.")
    parser.add_argument("--group", default="inventory-reconciliation")
    parser.add_argument("--max-messages", type=int)
    parser.add_argument("--metrics-json", type=Path)
    parser.add_argument("--rebuild", action="store_true")
    args = parser.parse_args()
    if args.max_messages is not None and args.max_messages < 1:
        parser.error("--max-messages must be positive")
    if args.metrics_json and args.max_messages is None:
        parser.error("--metrics-json requires --max-messages")

    topic = os.getenv("KAFKA_TOPIC", "inventory.events")
    if args.rebuild:
        replay_topic = os.getenv("KAFKA_REPLAY_TOPIC")
        if not replay_topic or replay_topic == topic or not os.getenv("DATABASE_URL"):
            parser.error("--rebuild requires a separate KAFKA_REPLAY_TOPIC and an explicit DATABASE_URL")
        topic = replay_topic

    timings = []
    with psycopg.connect(os.getenv("DATABASE_URL", LOCAL_DATABASE_URL), autocommit=True) as db:
        prepare_demo(db)
        consumer = Consumer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"),
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": os.getenv("KAFKA_SESSION_TIMEOUT_MS", "45000"),
            "heartbeat.interval.ms": 2000,
        })
        try:
            consumer.subscribe([topic])
            remaining = args.max_messages
            while remaining is None or remaining > 0:
                message = consumer.poll(1 if remaining is None else 60)
                if message is None:
                    if remaining is not None:
                        raise TimeoutError(f"Timed out waiting for {remaining} more event(s)")
                    continue
                if message.error():
                    raise KafkaException(message.error())

                start = time.perf_counter()
                summary = process_event(db, message.value(), rebuild=args.rebuild)
                offsets = consumer.commit(message=message, asynchronous=False)
                for offset in offsets:
                    if offset.error:
                        raise KafkaException(offset.error)
                if args.metrics_json:
                    timings.append((time.perf_counter() - start) * 1000)
                print(summary, flush=True)
                if remaining is not None:
                    remaining -= 1
        finally:
            consumer.close()
    if args.metrics_json:
        timings.sort()
        args.metrics_json.write_text(json.dumps({
            "messages": len(timings),
            "p95_processing_ms": timings[math.ceil(0.95 * len(timings)) - 1],
        }), encoding="utf-8")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
