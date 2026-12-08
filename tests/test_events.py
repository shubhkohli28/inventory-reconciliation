import json

import pytest

from inventory.events import Shipment


def event_bytes(**changes):
    payload = {
        "event_type": "shipment_dispatched",
        "event_id": "shipment-001",
        "warehouse_id": "WH-01",
        "sku": "SKU-001",
        "quantity": 2,
    }
    return json.dumps(payload | changes).encode()


def test_parse_shipment():
    assert Shipment.from_json(event_bytes()) == Shipment("shipment-001", "WH-01", "SKU-001", 2)


@pytest.mark.parametrize("changes", [
    {"event_id": " "},
    {"event_type": "unknown"},
    {"quantity": True},
    {"quantity": 0},
    {"quantity": 2_147_483_648},
])
def test_reject_invalid_event(changes):
    with pytest.raises(ValueError):
        Shipment.from_json(event_bytes(**changes))
