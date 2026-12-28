import json

from prometheus_client import Counter, Gauge, Histogram

DELIVERIES = Counter("inventory_deliveries", "Committed Kafka deliveries, including retries")
REJECTED = Counter("inventory_rejections", "Rejected ingress deliveries, including retries")
LATENCY = Histogram(
    "inventory_processing_seconds",
    "Batch delivery to synchronous offset commit",
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10),
)
LAG = Gauge("inventory_lag", "Sum of known committed-offset lag on assigned partitions")


def update_lag(stats):
    partitions = (p for topic in json.loads(stats)["topics"].values() for p in topic["partitions"].values())
    LAG.set(
        sum(
            p["consumer_lag"]
            for p in partitions
            if p.get("fetch_state") == "active" and p.get("consumer_lag", -1) >= 0
        )
    )
