# Inventory Reconciliation Engine

Inventory updates arrive as events from different systems. The first milestone handles duplicate shipment messages. A shipment for two units takes stock from 10 to 8 even if Kafka delivers the event again or a new consumer group replays the topic.

The Python consumer records an event ID and updates PostgreSQL in a single transaction. It commits the Kafka offset after that transaction succeeds. Identical events are skipped on replay. Reusing an event ID for a different shipment stops processing with an error.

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

## Verify

```powershell
$env:TEST_DATABASE_URL = 'postgresql://inventory:inventory-local@127.0.0.1:15432/inventory'
.\.venv\Scripts\python.exe -m pytest
```

The PostgreSQL tests use isolated schemas. GitHub Actions also runs the two-message demo against Kafka and PostgreSQL.

## Scope

This milestone supports shipment deductions for one seeded inventory item. Later milestones will reconcile orders, shipments, and warehouse snapshots, surface discrepancies through FastAPI, and add a read-only evidence assistant.
