# Inventory Reconciliation Engine

Inventory updates arrive as events from different systems. This engine tracks orders, shipments, receipts, and physical counts through Kafka and PostgreSQL. It deduplicates events, waits for late movements before classifying a count, and lets a reviewer approve a stock correction with a record of the decision.

## Scaling and recovery

**2.38× median throughput** with three consumer processes versus one on a 10,000-event workload. The trade-off was higher batch latency. All 100 warehouse/SKU balances matched in every run.

| Input | Workers at start | Events/s | Batch p95 | Batch p99 |
| --- | ---: | ---: | ---: | ---: |
| 10,000 ordered | 1 | 922 | 46.9 ms | 63.6 ms |
| 10,000 ordered | 3 | 2,194 | 56.8 ms | 67.2 ms |
| 50,000 ordered | 3 | 2,334 | 51.5 ms | 71.3 ms |
| 100,000 ordered | 3 | 2,300 | 52.9 ms | 63.2 ms |
| 100,000 mixed with worker loss | 3 → 2 | 1,820 | 46.9 ms | 59.0 ms |

The mixed run sent 80,000 distinct movements out of order, 20,000 duplicates and one extra malformed record. After a worker was killed, a surviving worker committed progress on its partitions after 15.65 seconds. All six partitions drained, the malformed record was quarantined, and a fresh database matched every movement row and item balance after replay from the outbox.

The 10,000-event ordered rows show medians of three runs each. Larger rows are single runs. These are local synthetic measurements on a 9-logical-CPU Linux sandbox with memory-backed temporary storage, Python 3.12.16, a single Kafka 4.1.0 broker and PostgreSQL 16.2. Timing starts with an assigned consumer group and includes publishing through committed offsets. Latency measures batch delivery to commit for up to 32 records, excluding queue time. The single-partition demo below uses a different workload and timing boundary.

[Reproduce the benchmarks, run the monitoring stack and test Kubernetes](docs/scaling.md) · [Raw run data](docs/benchmark-results.json)

## Run the portfolio demo

![Terminal replay showing duplicate shipment handling, a stock discrepancy, operator denial, and reviewer approval](docs/demo.gif)

Terminal replay from the [passing GitHub Actions run](https://github.com/shubhkohli28/inventory-reconciliation/actions/runs/48277391462).

Open Docker Desktop, then run this from the repository root in PowerShell with Python 3.11 or newer.

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\demo.ps1
```

The script starts the services, publishes a duplicate shipment and a warehouse count, verifies the operator gets HTTP 403, then checks that reviewer approval changes stock from 9 to 8 exactly once. It creates and cleans up a separate test database and Kafka topic. Kafka and PostgreSQL remain running for the manual walkthrough.

The Python consumer records an event ID and updates PostgreSQL in a single transaction. It commits the Kafka offset after that transaction succeeds. Identical events are skipped on replay. Conflicting IDs and malformed ingress records are saved in the dead_letters table. Invalid archive records halt replay.

When a warehouse count arrives, the consumer compares it with the ledger stock and saves both values. Differences are available through the `inventory_discrepancies` view. A count provides evidence for review and leaves ledger stock unchanged.

## Run the duplicate shipment demo

Use Docker Desktop with Compose and Python 3.11 or newer. The demo uses host ports 19092 and 15432 so it can run alongside the earlier Kafka and PostgreSQL exercises.

```powershell
docker compose up -d --wait
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic inventory.events --partitions 1 --replication-factor 1

py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[test]"

$event = '{"event_id":"shipment-001","event_type":"shipment_dispatched","warehouse_id":"WH-01","sku":"SKU-001","quantity":2}'
@($event, $event) | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic inventory.events

.\.venv\Scripts\python.exe -m inventory.consumer --group demo-first --max-messages 2
.\.venv\Scripts\python.exe -m inventory.consumer --group demo-replay --max-messages 2
```

On a fresh dataset, the first run prints `Applied shipment-001 | stock=8` and `Skipped duplicate shipment-001 | stock=8`. The replay run skips both messages, with stock still at 8. Omit `--max-messages` to run continuously. Set `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, or `DATABASE_URL` to use different services.

## Reconcile a warehouse count

After running the shipment demo, publish a count of 6 units twice. Use the same consumer group so it resumes after the shipments.

```powershell
$count = '{"event_id":"count-001","event_type":"warehouse_counted","warehouse_id":"WH-01","sku":"SKU-001","counted_stock":6}'
@($count, $count) | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic inventory.events
.\.venv\Scripts\python.exe -m inventory.consumer --group demo-first --max-messages 2
docker compose exec -T postgres psql -U inventory -d inventory -c "SELECT event_id, expected_stock, counted_stock, variance FROM inventory_discrepancies"
```

The consumer records one discrepancy with expected stock 8, counted stock 6, and variance -2. The duplicate returns the original comparison. The variance is counted stock minus expected stock.

## Handle a late shipment

After the first two demos, the ledger has 8 units. Publish a count of 6 that covers shipments through sequence 1, followed by shipment 2 and then the delayed shipment 1.

```powershell
$lateCount = '{"event_id":"count-late","event_type":"warehouse_counted","warehouse_id":"WH-01","sku":"SKU-001","counted_stock":6,"shipment_watermark":1}'
$shipment2 = '{"event_id":"seq-later","event_type":"shipment_dispatched","warehouse_id":"WH-01","sku":"SKU-001","quantity":1,"sequence":2}'
$shipment1 = '{"event_id":"seq-first","event_type":"shipment_dispatched","warehouse_id":"WH-01","sku":"SKU-001","quantity":2,"sequence":1}'
@($lateCount, $shipment2, $shipment1, $lateCount) | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic inventory.events
.\.venv\Scripts\python.exe -m inventory.consumer --group demo-first --max-messages 4
```

The count stays pending until shipment 1 arrives. It then matches the expected 6 units at its checkpoint, even though the current ledger is 5 after both shipments. The repeated count returns the saved result.

Movement sequences are dense and start at 1 for each warehouse and SKU. The existing field `shipment_watermark` now covers sequenced shipments, receipts, and corrections. When an item first uses a sequence or watermark, the current ledger becomes the opening stock. From then on, new movements require a sequence. Earlier unsequenced events can still be replayed, and counts without a watermark retain their immediate comparison behavior. A missing movement keeps the count pending until the gap is filled.

Sequenced movements wait in PostgreSQL until the preceding movements can be applied. If stock is 1 and a 3-unit shipment at sequence 2 arrives before a 5-unit receipt at sequence 1, the consumer durably records the shipment and commits its Kafka offset. It then keeps consuming. When the receipt arrives, the engine applies both movements in order and finishes at 3. An operator can inspect the queue with `GET /movements/pending`.

## Review a case and approve a correction

After the earlier demos, publish an order and its shipment, receive new stock, and capture a fresh physical count. The first shipment here reaches the engine before the order and the earlier receipt.

```powershell
$order = '{"event_id":"order-event","event_type":"order_placed","warehouse_id":"WH-01","sku":"SKU-001","quantity":2,"order_id":"order-001"}'
$ship = '{"event_id":"ship-order","event_type":"shipment_dispatched","warehouse_id":"WH-01","sku":"SKU-001","quantity":2,"sequence":4,"order_id":"order-001"}'
$receipt = '{"event_id":"receipt-001","event_type":"stock_received","warehouse_id":"WH-01","sku":"SKU-001","quantity":4,"sequence":3}'
$review = '{"event_id":"count-review","event_type":"warehouse_counted","warehouse_id":"WH-01","sku":"SKU-001","counted_stock":6,"shipment_watermark":4}'
@($ship, $receipt, $order, $review) | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic inventory.events
.\.venv\Scripts\python.exe -m inventory.consumer --group demo-first --max-messages 4
```

Set separate operator and reviewer tokens in the API terminal and start FastAPI on localhost. The example tokens below are for the local demo only.

```powershell
$env:INVENTORY_OPERATOR_TOKEN = 'inventory-demo-operator'
$env:INVENTORY_REVIEWER_TOKEN = 'inventory-demo-reviewer'
.\.venv\Scripts\python.exe -m uvicorn inventory.api:app --host 127.0.0.1 --port 8000
```

Open [the API console](http://127.0.0.1:8000/docs) and use **Authorize**. Inspect `GET /orders/order-001` and `GET /counts/count-review`. The order is fulfilled and the count shows a shortage of one. Use the operator token to post a justification to `POST /counts/count-review/correction`. Switch to the reviewer token to call `POST /counts/count-review/correction/approve`. Stock moves from 7 to 6, and re-approval returns the saved decision. The correction is ledger movement 5. Producers should continue at sequence 6 after that approval.

The API rejects corrections from historical comparisons, stale proposals, and sequenced items with unresolved gaps. `GET /counts?status=pending&pending_minutes=5` lists counts waiting five minutes or more, including the number of missing movements. The endpoint reports aged gaps for polling.

### Ask about the evidence

Call `POST /counts/count-review/explain` with a JSON question such as `{"question":"Why did stock differ?"}`. The response includes evidence directly from the database and a deterministic summary by default. To enable the tool-calling assistant, run Ollama locally with a tool-capable model, then set `OLLAMA_MODEL` before starting the API. The assistant can request the selected count and up to 100 checkpoint movements. It has no correction or approval tools. Use the returned evidence to verify any model explanation.

## Verify

```powershell
$env:TEST_DATABASE_URL = 'postgresql://inventory:inventory-local@127.0.0.1:15432/inventory'
.\.venv\Scripts\python.exe -m pytest
```

The PostgreSQL tests use isolated schemas. GitHub Actions sends duplicate and out-of-order events through Kafka, replays them from a fresh consumer group, and checks the results in PostgreSQL.

## Rebuild and benchmark recovery

Run the benchmark after installing the package and starting Compose. It creates two disposable PostgreSQL databases and two single-partition Kafka topics.

```powershell
.\.venv\Scripts\python.exe scripts/benchmark.py --pairs 150
```

The workload delivers shipments before their receipts, repeats shipment IDs, and kills the consumer after a pending shipment reaches PostgreSQL. The replacement consumer resumes with the same Kafka group. The script then approves a correction and simulates a publisher interruption after Kafka acknowledges an event but before PostgreSQL marks it as published. It retries the outbox and rebuilds the ledger in a fresh database, comparing stock, counts, discrepancies, and approved correction records. With 150 pairs, the final approved stock is 300.

The JSON report includes throughput across the restarted consumer invocation, p95 time from receiving a message to committing its Kafka offset, and the runner environment. The benchmark uses a six-second Kafka group session timeout so the broker can replace the killed worker promptly. These are single-worker measurements for the generated workload.

One [verified GitHub Actions run](https://github.com/shubhkohli28/inventory-reconciliation/actions/runs/48304129297) used an x86-64 Linux runner with 4 logical CPUs and Python 3.12.16.

| Metric | Result |
| --- | ---: |
| Kafka input records | 454 |
| Records processed after restart | 452 |
| Throughput including worker startup and group recovery | 62.68 events/s |
| p95 from delivery to offset commit | 4.824 ms |
| Final approved stock | 300 |
| Fresh database matched source audit and balances | Yes |

For a manual rebuild, create a separate replay topic and an empty database. Set `KAFKA_REPLAY_TOPIC` to the new topic, then run `python -m inventory.outbox` against the source database until the outbox is drained. Run `python -m inventory.consumer --rebuild --group fresh-rebuild` against the empty database by changing `DATABASE_URL`. Use a new consumer group for each rebuild. The publisher sends one ordered record at a time and marks it published only after Kafka acknowledges it. A retry can send the same record twice, so replay uses the original event identities. The approved correction and its outbox event commit together.

## Scope

The original demo starts with one seeded item and one Kafka partition. The scale demo uses a separately provisioned catalog and six input partitions. Producers supply the movement checkpoint. The API uses two shared role tokens and assumes one sequence coordinator per item. A movement with a missing predecessor stays pending. A movement that would make stock negative even at its own sequence stays blocked for operator review, along with later movements for that item. Unsequenced shipments keep their original stock validation.

Fresh reconstruction requires an archive from the start of the demo, including the seeded balance. Older database history, unapproved proposals, and events processed before the outbox was added are outside the archive. Run the publisher only against a trusted, retained replay topic with one partition. A shared or production broker needs access controls on both topics.
