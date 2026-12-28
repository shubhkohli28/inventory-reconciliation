# Reconciliation under load

The scaling path uses a separate six-partition input topic. The original one-partition demo and ordered replay topic still work. Use a disposable development stack for these examples.

## Run three workers and a dashboard

Use Bash, Python 3.11+, Docker Compose and a free localhost port for each service (15432, 19092, 9090, 3000). From the repository root, install the package in an activated virtual environment.

```bash
python -m pip install -e '.[test]'
export GRAFANA_PASSWORD="$(python -c 'import secrets; print(secrets.token_urlsafe(24))')"
stack() { docker compose -f compose.yaml -f compose.scale.yaml "$@"; }
stack up -d --wait kafka postgres
python -m inventory.catalog < deploy/catalog.json
stack up -d --build --scale worker=3
KAFKA_TOPIC=inventory.keyed python -m inventory.producer < deploy/events.jsonl
stack exec -T postgres psql -U inventory -d inventory -c 'TABLE inventory'
```

Expect WH-01 / SKU-002 to hold 14 after a late receipt releases its pending shipment. WH-02 / SKU-001 should hold 27. Repeating the producer command should leave both unchanged. Run catalog provisioning only before traffic. It refuses to overwrite active balances. Keep the exact opening catalog for fresh database replay.

Open [the inventory dashboard](http://localhost:3000/d/inventory) with user `admin` and the local value of `GRAFANA_PASSWORD`. [Prometheus targets](http://localhost:9090/targets) should show one endpoint per worker. Allow two scrapes before interpreting rate graphs. Run `stack down` to stop services. Database and broker volumes persist.

## Ordering and failure semantics

- The producer uses compact JSON bytes for `[warehouse_id,sku]` as the Kafka key. Use the supplied producer and keep the partition count and partitioner fixed. A partition-count change requires draining and migrating the input topic. Provision items first. Keep one sequence issuer per item and globally unique event identities.
- Single-partition ingress still accepts legacy keys. Multi-partition ingress checks the supplied key against the payload. The producer controls actual partition placement. The consumer cannot protect against manual partition overrides.
- PostgreSQL locks the item row through the ledger and outbox writes. Distinct items can commit independently. Journal IDs order changes within one item. IDs across unrelated items do not guarantee wall-clock commit order. Use a single, trusted replay partition. Seed a clean target from the same opening catalog first.
- Each event gets its own transaction. The worker commits explicit next offsets for the batch only after all included writes succeed. The CLI defaults to one record per commit. The container uses up to 32. A crash can redeliver an uncommitted batch. Matching event IDs are idempotent. Never treat Kafka delivery as exactly once.
- Malformed input, identity or sequence conflicts and invalid business events go to PostgreSQL `dead_letters` before offset acknowledgement. Unknown items and insufficient unsequenced stock require review. Missing sequenced predecessors remain pending. Invalid replay records and infrastructure failures stop processing so the consumer can retry from the last commit.
- Inspect rejected records with `SELECT topic, partition_id, offset_id, reason, rejected_at FROM dead_letters ORDER BY rejected_at DESC LIMIT 20`. The original bytes may contain sensitive values. Restrict access and set a retention policy. Correct and republish reviewed events with appropriate IDs. The quarantine key assumes topic names and offsets are never recycled against the same database.
- The six dashboard panels show committed delivery rate, known active-partition lag, batch p95/p99, rejections and reachable worker endpoints. Lag can read zero during initialization or reassignment. Check worker health and broker offsets before concluding the group is caught up. A scrapeable endpoint alone does not prove successful consumption.

## Reproduce the measurements

Start Kafka and PostgreSQL with `docker compose up -d --wait`. The scripts create uniquely named topics and disposable databases, so the local account needs create/drop privileges. Stop unrelated workloads for comparisons. Each command prints JSON and cleans up the temporary resources.

```bash
python scripts/benchmark.py --pairs 150
for workers in 1 3 3 1 1 3; do python scripts/scale.py --events 10000 --workers "$workers"; done
python scripts/scale.py --events 50000
python scripts/scale.py --events 100000
python scripts/scale.py --events 10000 --mixed --crash --replay
python scripts/scale.py --events 100000 --mixed --crash --replay
```

The normal workload alternates receipts and shipments across 50 SKUs in each of two warehouses. Every five movements add four units per item per round. The mixed workload delivers sequences 2, 2, 1, 4, 3 in each block. This creates 20% duplicates and out-of-order arrivals. Each block adds two units after deduplication. The crash option also injects one malformed message, kills a worker after at least 20% progress and observes a new commit on a previously handled, incomplete partition. At three workers the two survivors finish the run. The benchmark uses a six-second session timeout. The application default is 45 seconds.

Throughput starts just before producing the workload to a group with assigned partitions and ends when all broker offsets reach their high watermarks. It includes serialization, submission, processing, rebalances and the final polling interval. The added malformed record is excluded from the numerator. Timings start when a batch returns to Python and end at synchronous offset acknowledgement. Each delivery receives its batch duration. These percentiles exclude time in the queue, batch assembly and replay. Dashboard histograms instead weight batches equally.

Every run checks all expected balances, revisions, sequence cursors, applied movement count, archive count, rejection count and final Kafka offsets. The scale replay reads ordered outbox payloads directly into a second database, then compares all movement rows and item state. The smaller recovery benchmark separately exercises broker replay, interrupted publication, stock corrections and audit equality.

## Kubernetes smoke test

With Docker, kind, kubectl, jq and Bash 4+ installed, run `bash scripts/kind-smoke.sh`. It creates an isolated cluster with its own kubeconfig, loads the images, starts a broker and database, deploys three workers, checks the sample balances and removes the cluster. This is a single-node exercise.

For an existing development cluster, build and load `inventory-worker:review` on each node or substitute your registry image in [the deployment](../deploy/worker.yaml). Supply a Secret named `inventory-db` with key `url` and ConfigMap `inventory-kafka` with key `brokers`. Prepare the six-partition `inventory.keyed` topic and provision the catalog. Apply the manifest and check the rollout before sending events. Use a separate database and broker for the lab. The plaintext local services and demo credentials are unsuitable for public deployment.
