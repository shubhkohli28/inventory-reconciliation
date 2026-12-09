# Inventory Reconciliation Engine

Inventory updates arrive as events from different systems. The first milestone handles duplicate shipment messages. A shipment for two units takes stock from 10 to 8 even if Kafka delivers the event again or a new consumer group replays the topic.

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

## Verify

```powershell
$env:TEST_DATABASE_URL = 'postgresql://inventory:inventory-local@127.0.0.1:15432/inventory'
.\.venv\Scripts\python.exe -m pytest
```

The PostgreSQL tests use isolated schemas. GitHub Actions sends duplicate shipments and counts through Kafka, replays them from a fresh consumer group, and checks the stored discrepancy in PostgreSQL.

## Scope

The demo starts with one seeded item and one Kafka partition. It compares counts with the ledger as events are processed. A late shipment can change what stock should have been when a count was taken. Event-time reconciliation, order tracking, and the FastAPI discrepancy endpoint are future milestones.
