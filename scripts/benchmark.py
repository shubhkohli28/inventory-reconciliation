"""Run a disposable Kafka/PostgreSQL recovery benchmark against the local Compose services."""
import argparse
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql
from psycopg.conninfo import make_conninfo

from inventory.outbox import kafka_sender, publish_next
from inventory.review import approve_correction, propose_correction
from inventory.store import LOCAL_DATABASE_URL, prepare_demo


def event(event_type, event_id, **fields):
    return {
        "event_type": event_type, "event_id": event_id, "warehouse_id": "WH-01",
        "sku": "SKU-001", **fields,
    }


def worker_command(group, *arguments):
    return [sys.executable, "-m", "inventory.consumer", "--group", group, *arguments]


def wait_for_pending(db, worker):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if worker.poll() is not None:
            raise RuntimeError("Consumer exited before it saved the pending shipment")
        pending = db.execute(
            "SELECT applied FROM processed_events WHERE event_id = 'ship-1'"
        ).fetchone()
        if pending == (False,):
            return
        time.sleep(0.1)
    raise TimeoutError("Shipment did not become pending")


def committed_offset(bootstrap, topic, group):
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group})
    try:
        offset = consumer.committed([TopicPartition(topic, 0)], timeout=10)[0].offset
        if offset not in (1, 2):
            raise AssertionError(f"Unexpected offset after restart: {offset}")
        return offset
    finally:
        consumer.close()


def snapshot(db):
    queries = (
        "SELECT warehouse_id, sku, stock, revision, applied_through FROM inventory ORDER BY 1, 2",
        "SELECT event_id, expected_stock, counted_stock, variance, recorded_at FROM inventory_discrepancies ORDER BY 1",
        "SELECT event_id, expected_stock, counted_stock, recorded_at FROM warehouse_counts ORDER BY 1",
        "SELECT count_event_id, delta, justification, proposed_at, approved_at, applied_stock, applied_sequence "
        "FROM corrections ORDER BY 1",
    )
    return tuple(db.execute(query).fetchall() for query in queries)


def benchmark(source, target, source_url, target_url, topic, replay, bootstrap, pairs):
    group = "recovery-benchmark"
    env = {
        **os.environ, "DATABASE_URL": source_url, "KAFKA_BOOTSTRAP_SERVERS": bootstrap,
        "KAFKA_TOPIC": topic, "KAFKA_REPLAY_TOPIC": replay,
        "KAFKA_SESSION_TIMEOUT_MS": "6000",
    }
    prepare_demo(source)
    send = kafka_sender(topic, bootstrap)
    opening = event("shipment_dispatched", "opening-deduction", quantity=9)
    delayed = event("shipment_dispatched", "ship-1", quantity=3, sequence=2)
    for record in (opening, delayed):
        send(record["event_id"], record)

    with tempfile.TemporaryDirectory() as directory:
        with open(Path(directory) / "before-restart.log", "w+", encoding="utf-8") as output:
            worker = subprocess.Popen(worker_command(group), env=env, stdout=output, stderr=output)
            try:
                wait_for_pending(source, worker)
                assert source.execute("SELECT stock FROM inventory").fetchone() == (1,)
            except Exception:
                output.seek(0)
                print(output.read(), file=sys.stderr)
                raise
            finally:
                if worker.poll() is None:
                    worker.kill()
                worker.wait(timeout=10)

        offset = committed_offset(bootstrap, topic, group)
        expected = 1 + pairs * 2
        records = [event("warehouse_counted", "count-early", counted_stock=3, shipment_watermark=2)]
        for i in range(1, pairs + 1):
            ship = event("shipment_dispatched", f"ship-{i}", quantity=3, sequence=i * 2)
            receipt = event("stock_received", f"receipt-{i}", quantity=5, sequence=i * 2 - 1)
            records.extend([ship, ship, receipt])
        records.append(event(
            "warehouse_counted", "count-review", counted_stock=expected - 1, shipment_watermark=pairs * 2
        ))
        for record in records:
            send(record["event_id"], record)

        metrics_path = Path(directory) / "metrics.json"
        message_count = len(records) + 2 - offset
        start = time.perf_counter()
        completed = subprocess.run(
            worker_command(group, "--max-messages", str(message_count), "--metrics-json", str(metrics_path)),
            env=env, check=True, capture_output=True, text=True, timeout=90,
        )
        elapsed = time.perf_counter() - start
        metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
        assert metrics["messages"] == message_count
        assert "count-review" in completed.stdout

    assert source.execute(
        "SELECT expected_stock, counted_stock FROM warehouse_counts WHERE event_id = 'count-early'"
    ).fetchone() == (3, 3)
    assert source.execute("SELECT stock FROM inventory").fetchone() == (expected,)
    assert source.execute("SELECT count(*) FROM processed_events WHERE NOT applied").fetchone() == (0,)
    propose_correction(source, "count-review", "Benchmark recount confirmed")
    approved = approve_correction(source, "count-review")
    assert approved["applied_stock"] == expected - 1

    send_archive = kafka_sender(replay, bootstrap)

    def send_then_interrupt(event_id, payload):
        send_archive(event_id, payload)
        raise RuntimeError("Simulated interruption after the broker acknowledged the event")

    try:
        publish_next(source, send_then_interrupt)
    except RuntimeError as error:
        assert str(error).startswith("Simulated interruption")
    else:
        raise AssertionError("Expected the publisher interruption")
    assert source.execute("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL").fetchone() == (0,)
    published = 0
    while publish_next(source, send_archive):
        published += 1
    assert published == pairs * 2 + 4

    subprocess.run(
        worker_command("fresh-rebuild", "--rebuild", "--max-messages", str(published + 1)),
        env={**env, "DATABASE_URL": target_url}, check=True, capture_output=True, text=True, timeout=90,
    )
    assert snapshot(source) == snapshot(target)
    assert target.execute("SELECT count(*) FROM outbox").fetchone() == (0,)
    return {
        "host": platform.platform(),
        "logical_cpus": os.cpu_count(),
        "python": platform.python_version(),
        "source_events": len(records) + 2,
        "receipt_shipment_pairs": pairs,
        "forced_worker_restarts": 1,
        "consumer_session_timeout_ms": 6000,
        "simulated_outbox_interruptions": 1,
        "messages_after_restart": message_count,
        "events_per_second_including_worker_start": round(message_count / elapsed, 2),
        "p95_processing_ms": round(metrics["p95_processing_ms"], 3),
        "approved_stock": expected - 1,
        "fresh_rebuild_matches": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs", type=int, default=150)
    args = parser.parse_args()
    if not 1 <= args.pairs <= 1000:
        parser.error("--pairs must be between 1 and 1000")

    suffix = uuid4().hex[:12]
    names = ("bench_source_" + suffix, "bench_rebuild_" + suffix)
    topic, replay = ("bench-input-" + suffix, "bench-replay-" + suffix)
    base = os.getenv("DATABASE_URL", LOCAL_DATABASE_URL)
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    admin = AdminClient({"bootstrap.servers": bootstrap})
    topics = []
    databases = []
    with psycopg.connect(base, autocommit=True) as root:
        try:
            for name in names:
                root.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
                databases.append(name)
            futures = admin.create_topics([NewTopic(name, 1, 1) for name in (topic, replay)])
            for name, future in futures.items():
                future.result(timeout=15)
                topics.append(name)
            source_url, target_url = (make_conninfo(base, dbname=name) for name in names)
            with (
                psycopg.connect(source_url, autocommit=True) as source,
                psycopg.connect(target_url, autocommit=True) as target,
            ):
                result = benchmark(source, target, source_url, target_url, topic, replay, bootstrap, args.pairs)
            print(json.dumps(result, indent=2))
        except subprocess.CalledProcessError as error:
            print(error.stdout, error.stderr, file=sys.stderr)
            raise
        finally:
            for name in databases:
                root.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))
            if topics:
                for future in admin.delete_topics(topics).values():
                    future.result(timeout=15)


if __name__ == "__main__":
    main()
