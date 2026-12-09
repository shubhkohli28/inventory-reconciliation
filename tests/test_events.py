import json

import pytest

from inventory.events import Shipment, WarehouseCount, parse_event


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


def test_parse_warehouse_count_with_zero_stock():
    payload = event_bytes(event_type="warehouse_counted", event_id="count-001", counted_stock=0)
    assert parse_event(payload) == WarehouseCount("count-001", "WH-01", "SKU-001", 0)


@pytest.mark.parametrize("value", [-1, True, "6"])
def test_reject_invalid_count(value):
    with pytest.raises(ValueError, match="counted_stock"):
        parse_event(event_bytes(event_type="warehouse_counted", counted_stock=value))


def test_parse_ordering_fields():
    assert parse_event(event_bytes(sequence=2)).sequence == 2
    payload = event_bytes(event_type="warehouse_counted", counted_stock=10, shipment_watermark=0)
    assert parse_event(payload).shipment_watermark == 0


@pytest.mark.parametrize("value", [0, -1, True, None])
def test_reject_invalid_shipment_sequence(value):
    with pytest.raises(ValueError, match="sequence"):
        parse_event(event_bytes(sequence=value))
