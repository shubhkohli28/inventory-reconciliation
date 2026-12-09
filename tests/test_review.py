import json

import httpx
import pytest
from fastapi.testclient import TestClient

from inventory.api import app, db_session
from inventory.assistant import ask_model
from inventory.events import Order, Receipt, Shipment, WarehouseCount
from inventory.review import approve_correction, counts, order_status, propose_correction
from inventory.store import apply_movement, apply_shipment, reconcile_count, record_order


def test_receipt_increases_stock_once_and_counts_include_it(db):
    count = WarehouseCount("count-1", "WH-01", "SKU-001", 13, 1)
    assert reconcile_count(db, count).expected_stock is None
    receipt = Receipt("receipt-1", "WH-01", "SKU-001", 3, 1)
    assert apply_movement(db, receipt).stock == 13
    assert not apply_movement(db, receipt).applied
    assert reconcile_count(db, count).expected_stock == 13


def test_shipment_can_precede_order_and_replay_is_idempotent(db):
    apply_shipment(db, Shipment("shipment-1", "WH-01", "SKU-001", 2, order_id="order-1"))
    order = Order("order-event-1", "WH-01", "SKU-001", "order-1", 3)
    assert record_order(db, order)
    assert not record_order(db, order)
    assert order_status(db, "order-1")["shipped"] == 2
    apply_shipment(db, Shipment("shipment-2", "WH-01", "SKU-001", 1, order_id="order-1"))
    assert order_status(db, "order-1")["shipped"] == 3


def test_pending_counts_report_missing_movements(db):
    reconcile_count(db, WarehouseCount("pending", "WH-01", "SKU-001", 10, 2))
    apply_movement(db, Receipt("receipt-2", "WH-01", "SKU-001", 1, 2))
    cases = counts(db, "pending", 20, 0)
    assert len(cases) == 1
    assert cases[0]["missing_movements"] == 1
    assert counts(db, "discrepant", 20) == []


def test_late_receipt_drains_pending_shipment_once(db):
    apply_shipment(db, Shipment("opening", "WH-01", "SKU-001", 9))
    shipment = Shipment("ship-2", "WH-01", "SKU-001", 3, sequence=2)
    assert apply_shipment(db, shipment).pending
    assert apply_shipment(db, shipment).pending
    assert db.execute("SELECT stock FROM inventory").fetchone() == (1,)
    assert apply_movement(db, Receipt("receipt-1", "WH-01", "SKU-001", 5, 1)).stock == 3
    assert not apply_shipment(db, shipment).pending
    assert not apply_shipment(db, shipment).applied
    assert db.execute("SELECT stock, applied_through FROM inventory").fetchone() == (3, 2)


def test_stale_proposal_requires_new_count(db):
    reconcile_count(db, WarehouseCount("count-1", "WH-01", "SKU-001", 7))
    propose_correction(db, "count-1", "Verified a physical shortage")
    apply_shipment(db, Shipment("shipment-1", "WH-01", "SKU-001", 1))
    with pytest.raises(ValueError, match="Ledger changed"):
        approve_correction(db, "count-1")
    assert db.execute("SELECT stock FROM inventory").fetchone() == (9,)


def test_sequenced_correction_is_auditable_in_future_counts(db):
    reconcile_count(db, WarehouseCount("count-1", "WH-01", "SKU-001", 8, 0))
    propose_correction(db, "count-1", "Verified a physical shortage")
    approved = approve_correction(db, "count-1")
    assert approved["applied_sequence"] == 1
    assert approved["applied_stock"] == 8
    assert approve_correction(db, "count-1") == approved
    assert reconcile_count(db, WarehouseCount("count-2", "WH-01", "SKU-001", 8, 1)).variance == 0


def test_api_enforces_separate_roles_and_applies_approval_once(db, monkeypatch):
    monkeypatch.setenv("INVENTORY_OPERATOR_TOKEN", "test-operator")
    monkeypatch.setenv("INVENTORY_REVIEWER_TOKEN", "test-reviewer")
    monkeypatch.delenv("OLLAMA_MODEL", raising=False)
    reconcile_count(db, WarehouseCount("count-1", "WH-01", "SKU-001", 7))
    app.dependency_overrides[db_session] = lambda: db
    operator = {"Authorization": "Bearer test-operator"}
    reviewer = {"Authorization": "Bearer test-reviewer"}
    try:
        client = TestClient(app)
        assert client.get("/counts").status_code == 401
        found = client.get("/counts?status=discrepant", headers=operator)
        assert found.json()[0]["variance"] == -3
        explain = client.post("/counts/count-1/explain", headers=operator, json={"question": "What happened?"})
        assert explain.json()["mode"] == "evidence"
        assert client.post("/counts/count-1/correction/approve", headers=reviewer).status_code == 404
        proposal = client.post(
            "/counts/count-1/correction", headers=operator, json={"justification": "Recount confirmed"}
        )
        assert proposal.json()["approved_at"] is None
        assert db.execute("SELECT stock FROM inventory").fetchone() == (10,)
        assert client.post("/counts/count-1/correction/approve", headers=operator).status_code == 403
        result = client.post("/counts/count-1/correction/approve", headers=reviewer)
        assert result.json()["applied_stock"] == 7
        assert client.post("/counts/count-1/correction/approve", headers=reviewer).json() == result.json()
        assert db.execute("SELECT stock FROM inventory").fetchone() == (7,)
    finally:
        app.dependency_overrides.clear()


def test_model_can_only_read_evidence(monkeypatch):
    evidence = {"count": {"event_id": "count-1"}, "checkpoint_movements": []}
    responses = iter([
        {"tool_calls": [{"function": {"name": "get_count", "arguments": {}}}]},
        {"content": "The count event was count-1."},
    ])

    def answer(request):
        payload = json.loads(request.content)
        assert all(t["function"]["name"] != "approve_correction" for t in payload["tools"])
        if payload["messages"][-1]["role"] == "tool":
            assert json.loads(payload["messages"][-1]["content"]) == evidence["count"]
        return httpx.Response(200, json={"message": next(responses)})

    monkeypatch.setattr(
        "inventory.assistant.httpx.Client", lambda **_: httpx_client(transport=httpx.MockTransport(answer))
    )
    assert ask_model("test-model", "What was counted?", evidence) == "The count event was count-1."


httpx_client = httpx.Client
