import os
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from inventory.events import Shipment
from inventory.store import ShipmentResult, apply_shipment, prepare_demo


@pytest.fixture
def db():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to run PostgreSQL integration tests")
    schema = sql.Identifier(f"test_inventory_{uuid4().hex}")
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            connection.execute(sql.SQL("SET search_path TO {}").format(schema))
            prepare_demo(connection)
            yield connection
        finally:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def test_replay_does_not_deduct_twice(db):
    event = Shipment("shipment-001", "WH-01", "SKU-001", 2)
    assert apply_shipment(db, event) == ShipmentResult(True, 8)
    assert apply_shipment(db, event) == ShipmentResult(False, 8)


def test_reused_id_with_different_contents_fails(db):
    apply_shipment(db, Shipment("shipment-001", "WH-01", "SKU-001", 2))
    with pytest.raises(ValueError, match="different contents"):
        apply_shipment(db, Shipment("shipment-001", "WH-01", "SKU-001", 3))
    assert db.execute("SELECT stock FROM inventory").fetchone() == (8,)


def test_failed_deduction_does_not_record_event(db):
    event = Shipment("shipment-001", "WH-01", "SKU-001", 11)
    with pytest.raises(ValueError, match="insufficient stock"):
        apply_shipment(db, event)
    assert db.execute("SELECT count(*) FROM processed_events").fetchone() == (0,)
    assert db.execute("SELECT stock FROM inventory").fetchone() == (10,)
