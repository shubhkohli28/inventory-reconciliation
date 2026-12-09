import json

import pytest

from inventory.consumer import process_event
from inventory.outbox import publish_next


def shipment_payload():
    return json.dumps({
        "event_id": "ship-1", "event_type": "shipment_dispatched", "warehouse_id": "WH-01",
        "sku": "SKU-001", "quantity": 2,
    }).encode()


def test_outbox_retry_keeps_event_identity_and_applies_stock_once(db):
    process_event(db, shipment_payload())
    process_event(db, shipment_payload())
    delivered = []

    def interrupt(event_id, payload):
        delivered.append((event_id, payload))
        raise RuntimeError("broker acknowledged but worker stopped")

    with pytest.raises(RuntimeError, match="worker stopped"):
        publish_next(db, interrupt)

    assert publish_next(db, lambda event_id, payload: delivered.append((event_id, payload)))
    assert not publish_next(db, interrupt)
    assert delivered[0] == delivered[1]
    assert db.execute("SELECT stock FROM inventory").fetchone() == (8,)


def test_correction_archive_cannot_be_consumed_from_ingress(db):
    with pytest.raises(ValueError, match="trusted replay topic"):
        process_event(db, b'{"event_type":"correction_approved","event_id":"fake"}')
    assert db.execute("SELECT count(*) FROM outbox").fetchone() == (0,)
