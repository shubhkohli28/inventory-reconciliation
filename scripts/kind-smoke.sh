#!/usr/bin/env bash
# Creates a disposable cluster with its own kubeconfig. Never target the caller's cluster.
set -euo pipefail
temp=$(mktemp -d)
export KUBECONFIG="$temp/kubeconfig"
cluster="inventory-$$"
kind create cluster --name "$cluster" --wait 120s
cleanup() {
  kind delete cluster --name "$cluster"
  rm -rf "$temp"
}
trap cleanup EXIT

# Export only the node platform. Docker's multi-platform image store may
# retain an index without all its manifests, which kind cannot import.
docker buildx build --provenance=false --output "type=docker,dest=$temp/worker.tar" -t inventory-worker:review .
docker compose config --format json > "$temp/compose.json"
for name in postgres kafka; do
  image=$(jq -r --arg svc "$name" '.services[$svc].image' "$temp/compose.json")
  mapfile -t env_args < <(jq -r --arg svc "$name" '.services[$svc].environment | to_entries[] | "--env=" + .key + "=" + .value' "$temp/compose.json")
  kubectl run "$name" --image="$image" --restart=Never --overrides='{"spec":{"enableServiceLinks":false}}' "${env_args[@]}"
done
kubectl expose pod postgres --port=5432
kubectl expose pod kafka --port=9092
kind load image-archive "$temp/worker.tar" --name "$cluster"
if ! kubectl wait --for=condition=Ready pod/postgres pod/kafka --timeout=180s; then
  kubectl get events --sort-by=.metadata.creationTimestamp
  kubectl logs kafka || true
  kubectl logs postgres || true
  exit 1
fi
kubectl exec kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic inventory.keyed --partitions 6 --replication-factor 1
kubectl create secret generic inventory-db --from-literal=url=postgresql://inventory:inventory-local@postgres:5432/inventory
kubectl create configmap inventory-kafka --from-literal=brokers=kafka:9092
kubectl apply -f deploy/worker.yaml
if ! kubectl rollout status deployment/inventory-worker --timeout=120s; then
  kubectl get pods
  kubectl logs -l app=inventory-worker --tail=40
  exit 1
fi
kubectl exec -i deployment/inventory-worker -- python -m inventory.catalog < deploy/catalog.json
kubectl exec -i deployment/inventory-worker -- python -m inventory.producer < deploy/events.jsonl
for attempt in {1..60}; do
  rows=$(kubectl exec postgres -- psql -U inventory -d inventory -Atc "SELECT count(*) FROM inventory WHERE (warehouse_id, sku, stock) IN (('WH-01','SKU-002',14),('WH-02','SKU-001',27))")
  if [[ "$rows" == 2 ]]; then
    echo 'Verified both balances with three Kubernetes replicas'
    exit 0
  fi
  sleep 2
done
kubectl logs -l app=inventory-worker --tail=40
exit 1
