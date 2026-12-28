import argparse
import json
import math
import os
import signal
import time
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, KafkaException, TopicPartition
from prometheus_client import start_http_server

from inventory import metrics
from inventory.events import (
    Order,
    Receipt,
    Shipment,
    WarehouseCount,
    item_key,
    parse_record,
)
from inventory.outbox import archive_event
from inventory.review import replay_correction
from inventory.store import (
    LOCAL_DATABASE_URL,
    apply_movement,
    prepare_demo,
    reconcile_count,
    record_order,
)


def process_event(db, payload: bytes, *, rebuild: bool = False, required_key: bytes | None = None) -> str:
    if payload is None:
        raise ValueError("Unexpected tombstone")
    record = json.loads(payload, parse_constant=reject_constant)
    with db.transaction():
        if isinstance(record, dict) and record.get("event_type") == "correction_approved":
            if not rebuild:
                raise ValueError("Approved corrections may only be read from the trusted replay topic")
            replay_correction(db, record)
            return f"Replayed correction {record['count_event_id']} | stock={record['applied_stock']}"

        event = parse_record(record)
        if required_key is not None and required_key != item_key(event.warehouse_id, event.sku):
            raise ValueError("Expected a warehouse/SKU key")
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


def reject_constant(value):
    raise ValueError(f"Invalid JSON number {value}")


def handle(db, message, *, rebuild, keyed):
    if rebuild:  # Never skip a damaged archive entry.
        return process_event(db, message.value(), rebuild=True)
    try:
        return process_event(db, message.value(), required_key=(message.key() or b"") if keyed else None)
    except (
        ValueError,
        RecursionError,
        psycopg.errors.UniqueViolation,
        psycopg.errors.UntranslatableCharacter,
        psycopg.errors.InvalidTextRepresentation,
    ) as error:
        # Only acknowledge invalid input once a durable, idempotent rejection exists.
        # Infrastructure failures propagate to the worker and leave offsets unchanged.
        reason = str(error).replace("\x00", "?").encode("utf8", "replace").decode()[:500]
        db.execute(
            """
            INSERT INTO dead_letters (topic, partition_id, offset_id, message_key, payload, reason)
            VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
        """,
            (message.topic(), message.partition(), message.offset(), message.key(), message.value(), reason),
        )
        metrics.REJECTED.inc()
        return f"Rejected partition={message.partition()} offset={message.offset()}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Apply shipments and reconcile warehouse counts.")
    parser.add_argument("--group", default="inventory-reconciliation")
    parser.add_argument("--max-messages", type=int)
    parser.add_argument("--metrics-json", type=Path)
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--batch-size", type=int, default=1)
    parser.add_argument("--batch-log", type=Path, help="JSONL offset commit timings")
    parser.add_argument("--quiet", action="store_true")
    parser.add_argument("--metrics-port", type=int)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 500:
        parser.error("--batch-size must be 1..500")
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

    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    timings = []
    with psycopg.connect(os.getenv("DATABASE_URL", LOCAL_DATABASE_URL), autocommit=True) as db:
        prepare_demo(db)
        consumer = Consumer(
            {
                "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"),
                "group.id": args.group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "statistics.interval.ms": 2000,
                "stats_cb": metrics.update_lag,
                "session.timeout.ms": os.getenv("KAFKA_SESSION_TIMEOUT_MS", "45000"),
                "heartbeat.interval.ms": 2000,
            }
        )
        try:
            metadata = consumer.list_topics(topic, timeout=15).topics[topic]
            if metadata.error:
                raise KafkaException(metadata.error)
            keyed = len(metadata.partitions) > 1
            if args.rebuild and keyed:
                raise ValueError("Replay requires one partition")
            consumer.subscribe([topic])
            if args.metrics_port:
                start_http_server(args.metrics_port, addr=os.getenv("METRICS_HOST", "127.0.0.1"))
            remaining = args.max_messages
            deadline = time.monotonic() + 60
            while not stopping and (remaining is None or remaining > 0):
                size = min(args.batch_size, remaining or args.batch_size)
                messages = consumer.consume(size, timeout=0.1 if size > 1 else 1)
                if not messages:
                    if remaining is not None and time.monotonic() > deadline:
                        raise TimeoutError(f"Timed out waiting for {remaining} more event(s)")
                    continue
                start = time.perf_counter()
                positions = {}
                summaries = []
                for message in messages:
                    if message.error():
                        raise KafkaException(message.error())
                    summaries.append(handle(db, message, rebuild=args.rebuild, keyed=keyed))
                    positions[message.partition()] = message.offset() + 1
                offsets = [TopicPartition(topic, part, pos) for part, pos in positions.items()]
                for offset in consumer.commit(offsets=offsets, asynchronous=False):
                    if offset.error:
                        raise KafkaException(offset.error)
                elapsed = time.perf_counter() - start
                metrics.DELIVERIES.inc(len(messages))
                metrics.LATENCY.observe(elapsed)
                if args.metrics_json:
                    timings.extend([elapsed * 1000] * len(messages))
                if args.batch_log:
                    with args.batch_log.open("a", encoding="utf8") as log:
                        print(json.dumps([time.time(), len(messages), elapsed * 1000, positions]), file=log)
                if not args.quiet:
                    print("\n".join(summaries), flush=True)
                if remaining is not None:
                    remaining -= len(messages)
                deadline = time.monotonic() + 60
        finally:
            consumer.close()
    if args.metrics_json and timings:
        timings.sort()
        args.metrics_json.write_text(
            json.dumps(
                {
                    "messages": len(timings),
                    "p95_processing_ms": timings[math.ceil(0.95 * len(timings)) - 1],
                }
            ),
            encoding="utf-8",
        )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
