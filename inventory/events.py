import json
from dataclasses import dataclass


@dataclass(frozen=True)
class Shipment:
    event_id: str
    warehouse_id: str
    sku: str
    quantity: int
    sequence: int | None = None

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
    shipment_watermark: int | None = None


def optional_sequence(data: dict, field: str, minimum: int) -> int | None:
    if field not in data:
        return None
    value = data[field]
    if type(value) is not int or not minimum <= value <= 2_147_483_647:
        raise ValueError(f"{field} must be an integer between {minimum} and 2147483647")
    return value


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
        return Shipment(*identity, quantity, optional_sequence(data, "sequence", 1))

    if data.get("event_type") == "warehouse_counted":
        counted_stock = data.get("counted_stock")
        if type(counted_stock) is not int or not 0 <= counted_stock <= 2_147_483_647:
            raise ValueError("counted_stock must be a nonnegative PostgreSQL integer")
        return WarehouseCount(
            *identity, counted_stock, optional_sequence(data, "shipment_watermark", 0)
        )

    raise ValueError("Unsupported inventory event type")
