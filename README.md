# Inventory Reconciliation Engine

Inventory updates arrive as events from different systems. This engine tracks orders, shipments, receipts, and physical counts through Kafka and PostgreSQL. It deduplicates events, waits for late movements before classifying a count, and lets a reviewer approve a stock correction with a record of the decision.

## Run the portfolio demo

![Terminal replay showing duplicate shipment handling, a stock discrepancy, operator denial, and reviewer approval](docs/demo.gif)

Terminal replay from the [passing GitHub Actions run](https://github.com/shubhkohli28/inventory-reconciliation/actions/runs/48277391462).

Open Docker Desktop, then run this from the repository root in PowerShell with Python 3.11 or newer.

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\demo.ps1
```

The script starts the services, publishes a duplicate shipment and a warehouse count, verifies the operator gets HTTP 403, then checks that reviewer approval changes stock from 9 to 8 exactly once. It creates and cleans up a separate test database and Kafka topic. Kafka and PostgreSQL remain running for the manual walkthrough.

The Python consumer records an event ID and updates PostgreSQL in a single transaction. It commits the Kafka offset after that transaction succeeds. Identical events are skipped on replay. Reusing an event ID with different contents for the same event type stops processing with an error.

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

## Scope

The demo starts with one seeded item and one Kafka partition. Producers supply the movement checkpoint. The API is meant for a local demonstration with two shared role tokens and one sequence coordinator per item. A movement that would make the current ledger negative stops the consumer without committing its offset for operator review. The system does not hold or retry that movement while awaiting a later receipt. Its pending-count endpoint does not send notifications.
