"""Run an isolated, keyed Kafka benchmark. Requires database and topic creation rights."""

import argparse
import json
import math
import os
import platform
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql
from psycopg.conninfo import make_conninfo

from inventory.catalog import provision
from inventory.consumer import process_event
from inventory.producer import publish
from inventory.store import LOCAL_DATABASE_URL, prepare_demo

PARTITIONS = 6
ITEMS = [{"warehouse_id": f"WH-{w}", "sku": f"SKU-{i}", "stock": 10} for w in range(2) for i in range(50)]


def workload(n, mixed):
    for block in range(n // 5):
        item = ITEMS[block % len(ITEMS)]
        start = 4 * (block // len(ITEMS))
        for j in [2, 2, 1, 4, 3] if mixed else [1, 2, 3, 4, 5]:
            yield json.dumps(
                {
                    "warehouse_id": item["warehouse_id"],
                    "sku": item["sku"],
                    "event_id": f"{block}-{j}",
                    "event_type": "stock_received" if j % 2 else "shipment_dispatched",
                    "quantity": 2 if j % 2 else 1,
                    "sequence": start + j if mixed else block // len(ITEMS) * 5 + j,
                }
            ).encode()


@contextmanager
def database(base):
    name = "scale_" + uuid4().hex
    identifier = sql.Identifier(name)
    with psycopg.connect(base, autocommit=True) as root:
        root.execute(sql.SQL("CREATE DATABASE {}").format(identifier))
        try:
            url = make_conninfo(base, dbname=name)
            with psycopg.connect(url, autocommit=True) as db:
                prepare_demo(db)
                provision(db, ITEMS)
                yield db, url
        finally:
            root.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(identifier))


def verify(db, n, mixed):
    rounds = n // (5 * len(ITEMS))
    count = rounds * (4 if mixed else 5)
    expected = 10 + rounds * (2 if mixed else 4)
    balances = db.execute("""
        SELECT warehouse_id,sku,stock,revision,applied_through
        FROM inventory WHERE warehouse_id IN ('WH-0','WH-1') ORDER BY 1,2
    """).fetchall()
    assert balances == sorted((i["warehouse_id"], i["sku"], expected, count, count) for i in ITEMS)
    assert db.execute("SELECT count(*),bool_and(applied) FROM processed_events").fetchone() == (
        count * len(ITEMS),
        True,
    )
    return balances


def replay(db, base, n, mixed, balances):
    with database(base) as (target, _):
        with db.transaction(), db.cursor(name="archive") as rows:
            rows.execute("SELECT payload::text FROM outbox ORDER BY id")
            for (payload,) in rows:
                process_event(target, payload.encode(), rebuild=True)
        assert verify(target, n, mixed) == balances
        query = "SELECT * FROM processed_events ORDER BY event_id"
        assert db.execute(query).fetchall() == target.execute(query).fetchall()


def run(args, db, url, config, topic, directory):
    group = topic
    workers = []
    probe = Consumer({**config, "group.id": group, "enable.auto.commit": False})
    parts = [TopicPartition(topic, p) for p in range(PARTITIONS)]
    producer = Producer({**config, "enable.idempotence": True})

    def spawn():
        log = directory / f"{len(workers)}.jsonl"
        env = {**os.environ, "KAFKA_TOPIC": topic, "KAFKA_SESSION_TIMEOUT_MS": "6000", "DATABASE_URL": url}
        workers.append(
            subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "inventory.consumer",
                    "--quiet",
                    "--group",
                    group,
                    "--batch-size",
                    str(args.batch_size),
                    "--batch-log",
                    str(log),
                ],
                env=env,
            )
        )

    def progress():
        return [max(0, p.offset) for p in probe.committed(parts, timeout=10)]

    def check():
        if time.monotonic() > deadline:
            raise TimeoutError("No completion before benchmark deadline")
        if any(w.poll() is not None for w in workers if w is not victim):
            raise RuntimeError("Consumer exited unexpectedly")
        time.sleep(0.1)

    victim = None
    recovered = None
    try:
        for _ in range(args.workers):
            spawn()
        deadline = time.monotonic() + 90
        admin = AdminClient(config)
        while True:
            check()
            desc = admin.describe_consumer_groups([group])[group].result(timeout=10)
            if len(desc.members) == args.workers and all(
                m.assignment and m.assignment.topic_partitions for m in desc.members
            ):
                break
        if args.crash:
            producer.produce(topic, key=b"invalid", value=b"{")
            if producer.flush(10):
                raise TimeoutError("Invalid fixture delivery failed")
        start = time.perf_counter()
        publish(producer, topic, workload(args.events, args.mixed))
        ends = [probe.get_watermark_offsets(p, timeout=10)[1] for p in parts]
        assert min(ends) > 0 and sum(ends) == args.events + int(args.crash)
        deadline = time.monotonic() + 1800
        while True:
            check()
            current = progress()
            if args.crash and victim is None and sum(current) >= args.events // 5:
                logs = [p for p in directory.glob("*.jsonl") if p.stat().st_size]
                if len(logs) != args.workers:
                    continue
                log = max(logs, key=lambda path: path.stat().st_size)
                victim = workers[int(log.stem)]
                victim.kill()
                victim.wait(timeout=10)
                killed = time.perf_counter()
                # A batch can contain just one of a worker's assigned partitions.
                # Count progress on any partition the victim was processing.
                owned = {int(part) for line in log.read_text().splitlines() for part in json.loads(line)[3]}
                before = progress()
                pending = [i for i in owned if before[i] < ends[i]]
                assert pending, "Worker already drained. Increase workload."
                if args.workers == 1:
                    spawn()
            elif victim and recovered is None and any(current[i] > before[i] for i in pending):
                recovered = round(time.perf_counter() - killed, 3)
            if current == ends:
                break
        elapsed = time.perf_counter() - start
        assert not args.crash or recovered is not None
    finally:
        for w in workers:
            if w.poll() is None:
                w.terminate()
        for w in workers:
            try:
                w.wait(timeout=15)
            except subprocess.TimeoutExpired:
                w.kill()
                w.wait()
        probe.close()

    timings = []
    per_worker = []
    for log in sorted(directory.glob("*.jsonl")):
        total = 0
        for line in log.read_text().splitlines():
            _, size, ms, _ = json.loads(line)
            timings.extend([ms] * size)
            total += size
        per_worker.append(total)
    timings.sort()
    assert len(per_worker) == len(workers) and min(per_worker) > 0
    assert len(timings) == sum(ends) or args.crash
    balances = verify(db, args.events, args.mixed)
    rejected = db.execute("SELECT count(*) FROM dead_letters").fetchone()[0]
    assert rejected == int(args.crash)
    archived = db.execute("SELECT count(*) FROM outbox").fetchone()[0]
    assert archived == args.events * (4 if args.mixed else 5) // 5
    if args.replay:
        replay(db, os.getenv("DATABASE_URL", LOCAL_DATABASE_URL), args.events, args.mixed, balances)
    return {
        **vars(args),
        "partitions": PARTITIONS,
        "items": len(ITEMS),
        "archived": archived,
        "dead_letters": rejected,
        "worker_deliveries": per_worker,
        "zero_lag": True,
        "elapsed_s": round(elapsed, 3),
        "events_per_second": round(args.events / elapsed, 2),
        "p95_ms": round(timings[math.ceil(0.95 * len(timings)) - 1], 3),
        "p99_ms": round(timings[math.ceil(0.99 * len(timings)) - 1], 3),
        "first_recovered_commit_s": recovered,
        "balance_mismatches": 0,
        "python": platform.python_version(),
        "cpus": os.cpu_count(),
        "platform": platform.platform(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=10000)
    parser.add_argument("--workers", type=int, choices=range(1, 7), default=3)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--mixed", action="store_true", help="20 percent duplicates and late receipts")
    parser.add_argument("--crash", action="store_true")
    parser.add_argument("--replay", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Benchmark assertions require Python without -O")
    if args.events < 500 or args.events % 500 or not 1 <= args.batch_size <= 500:
        parser.error("Use a positive multiple of 500 events and batch size 1..500")
    config = {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")}
    topic = "scale-" + uuid4().hex
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, PARTITIONS, 1)])[topic].result(timeout=30)
    try:
        with (
            database(os.getenv("DATABASE_URL", LOCAL_DATABASE_URL)) as (db, url),
            tempfile.TemporaryDirectory() as d,
        ):
            print(json.dumps(run(args, db, url, config, topic, Path(d))), flush=True)
    finally:
        admin.delete_topics([topic])[topic].result(timeout=30)


if __name__ == "__main__":
    main()
