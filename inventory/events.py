import json
from dataclasses import dataclass


@dataclass(frozen=True)
class Shipment:
    event_id: str
    warehouse_id: str
    sku: str
    quantity: int

    @classmethod
    def from_json(cls, payload: bytes) -> "Shipment":
        event = parse_event(payload)
        if not isinstance(event, cls):
            raise ValueError("Expected a shipment_dispatched event")
        return event


@dataclass(frozen=True)
class WarehouseCount:
    event_id: str
    warehouse_id: str
    sku: str
    counted_stock: int


def parse_event(payload: bytes) -> Shipment | WarehouseCount:
    data = json.loads(payload)
    if not isinstance(data, dict):
        raise ValueError("Expected an inventory event object")

    for field in ("event_id", "warehouse_id", "sku"):
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field} must be a nonempty string")

    identity = data["event_id"], data["warehouse_id"], data["sku"]
    if data.get("event_type") == "shipment_dispatched":
        quantity = data.get("quantity")
        if type(quantity) is not int or not 0 < quantity <= 2_147_483_647:
            raise ValueError("quantity must be a positive PostgreSQL integer")
        return Shipment(*identity, quantity)

    if data.get("event_type") == "warehouse_counted":
        counted_stock = data.get("counted_stock")
        if type(counted_stock) is not int or not 0 <= counted_stock <= 2_147_483_647:
            raise ValueError("counted_stock must be a nonnegative PostgreSQL integer")
        return WarehouseCount(*identity, counted_stock)

    raise ValueError("Unsupported inventory event type")
