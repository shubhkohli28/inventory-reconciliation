import json
import os
from unittest.mock import Mock

import psycopg
import pytest
from prometheus_client import generate_latest
from psycopg import sql

from inventory.catalog import provision
from inventory.consumer import handle, process_event
from inventory.events import item_key
from inventory.metrics import update_lag
from inventory.producer import publish

OTHER = {"warehouse_id": "WH-02", "sku": "SKU-001", "stock": 20}


def payload(**fields):
    return json.dumps(
        {
            "event_type": "shipment_dispatched",
            "event_id": "s1",
            "warehouse_id": "WH-01",
            "sku": "SKU-001",
            "quantity": 2,
            **fields,
        }
    ).encode()


def delivery(value, key=None):
    message = Mock()
    message.value.return_value = value
    message.key.return_value = key
    message.topic.return_value = "test"
    message.partition.return_value = 4
    message.offset.return_value = 7
    return message


def test_partition_key_cannot_collide_on_delimiters():
    assert item_key("a:b", "c") != item_key("a", "b:c")
    assert item_key("仓库", "item") == b'["\\u4ed3\\u5e93","item"]'


def test_publish_uses_item_not_event_identity():
    producer = Mock()
    producer.flush.return_value = 0
    publish(producer, "test", [payload(), payload(event_id="another")])
    assert [call.kwargs["key"] for call in producer.produce.call_args_list] == [
        item_key("WH-01", "SKU-001")
    ] * 2


def test_producer_must_receive_acknowledgements():
    producer = Mock()
    producer.flush.return_value = 1
    with pytest.raises(TimeoutError):
        publish(producer, "test", [payload()])


def test_catalog_is_atomic_and_cannot_reset_stock(db):
    process_event(db, payload())
    with pytest.raises(ValueError):
        provision(db, [OTHER, {**OTHER, "warehouse_id": "WH-01", "stock": 10}])
    assert db.execute("SELECT stock FROM inventory").fetchall() == [(8,)]


def test_concurrent_different_items_never_wait_on_global_journal(db):
    provision(db, [OTHER])
    schema = db.execute("SELECT current_schema()").fetchone()[0]
    with psycopg.connect(os.environ["TEST_DATABASE_URL"], autocommit=True) as second:
        second.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        second.execute("SET lock_timeout='500ms'")
        with db.transaction():
            process_event(db, payload(sequence=1))
            process_event(second, payload(warehouse_id="WH-02", event_id="s2", sequence=1))
            with pytest.raises(psycopg.errors.LockNotAvailable):
                process_event(second, payload(event_id="s3", sequence=2))
    assert db.execute("SELECT stock FROM inventory ORDER BY warehouse_id").fetchall() == [(8,), (18,)]


@pytest.mark.parametrize(
    "bad",
    [
        None,
        b"{",
        b"[]",
        b"NaN",
        b"\xff",
        payload(quantity=-1),
        payload(event_id="bad\x00"),
        payload(event_type="correction_approved"),
    ],
)
def test_rejection_is_durable_and_deduplicated(db, bad):
    for _ in range(2):
        assert handle(db, delivery(bad), rebuild=False, keyed=False).startswith("Rejected")
    assert db.execute("SELECT partition_id, offset_id, payload FROM dead_letters").fetchall() == [(4, 7, bad)]
    assert db.execute("SELECT count(*) FROM outbox").fetchone() == (0,)
    assert process_event(db, payload()).endswith("stock=8")


def test_wrong_key_is_quarantined_without_stock_change(db):
    handle(db, delivery(payload(), b"wrong"), rebuild=False, keyed=True)
    assert db.execute("SELECT count(*) FROM dead_letters").fetchone() == (1,)
    assert db.execute("SELECT stock FROM inventory").fetchone() == (10,)


def test_sequence_collision_rolls_back_before_rejection(db):
    process_event(db, payload(sequence=1))
    handle(db, delivery(payload(event_id="s2", sequence=1)), rebuild=False, keyed=False)
    assert db.execute("SELECT count(*) FROM dead_letters").fetchone() == (1,)
    assert db.execute("SELECT stock FROM inventory").fetchone() == (8,)


def test_damaged_archive_fails_closed(db):
    with pytest.raises(ValueError):
        handle(db, delivery(b"{"), rebuild=True, keyed=False)
    assert db.execute("SELECT count(*) FROM dead_letters").fetchone() == (0,)


def test_database_failure_propagates(db):
    db.execute("DROP TABLE dead_letters")
    with pytest.raises(psycopg.errors.UndefinedTable):
        handle(db, delivery(b"{"), rebuild=False, keyed=False)


def test_metrics_only_include_active_known_lag():
    update_lag(
        json.dumps(
            {
                "topics": {
                    "a": {
                        "partitions": {
                            "0": {"fetch_state": "active", "consumer_lag": 5},
                            "1": {"fetch_state": "active", "consumer_lag": -1},
                            "2": {"fetch_state": "stopped", "consumer_lag": 100},
                        }
                    }
                }
            }
        )
    )
    assert b"inventory_lag 5.0" in generate_latest()
