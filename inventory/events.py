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
        data = json.loads(payload)
        if not isinstance(data, dict) or data.get("event_type") != "shipment_dispatched":
            raise ValueError("Expected a shipment_dispatched event")

        for field in ("event_id", "warehouse_id", "sku"):
            value = data.get(field)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field} must be a nonempty string")

        quantity = data.get("quantity")
        if type(quantity) is not int or not 0 < quantity <= 2_147_483_647:
            raise ValueError("quantity must be a positive PostgreSQL integer")

        return cls(data["event_id"], data["warehouse_id"], data["sku"], quantity)
