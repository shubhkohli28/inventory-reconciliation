from psycopg import Connection
from psycopg.rows import dict_row

from inventory.store import lock_item


def counts(db: Connection, status: str, limit: int, pending_minutes: int | None = None):
    with db.cursor(row_factory=dict_row) as cur:
        return cur.execute("""
            SELECT c.event_id, c.warehouse_id, c.sku, c.expected_stock, c.counted_stock,
                c.counted_stock - c.expected_stock AS variance, c.shipment_watermark,
                c.recorded_at, inventory.stock AS current_stock,
                CASE WHEN c.expected_stock IS NULL THEN 'pending'
                     WHEN c.expected_stock = c.counted_stock THEN 'matched'
                     ELSE 'discrepant' END AS status,
                CASE WHEN c.expected_stock IS NULL THEN c.shipment_watermark - (
                    SELECT count(*) FROM processed_events AS e
                    WHERE e.warehouse_id = c.warehouse_id AND e.sku = c.sku
                      AND e.sequence <= c.shipment_watermark
                ) END AS missing_movements,
                EXISTS (SELECT 1 FROM corrections r
                    WHERE r.count_event_id = c.event_id AND r.approved_at IS NOT NULL) AS corrected
            FROM warehouse_counts AS c
            JOIN inventory USING (warehouse_id, sku)
            WHERE (%s = 'all'
                OR (%s = 'pending' AND c.expected_stock IS NULL)
                OR (%s = 'discrepant' AND c.expected_stock <> c.counted_stock))
              AND (%s::integer IS NULL OR c.recorded_at <= now() - make_interval(mins => %s))
            ORDER BY c.recorded_at DESC, c.event_id DESC LIMIT %s
        """, (status, status, status, pending_minutes, pending_minutes, limit)).fetchall()


def count_evidence(db: Connection, event_id: str):
    with db.cursor(row_factory=dict_row) as cur:
        count = cur.execute("""
            SELECT event_id, warehouse_id, sku, expected_stock, counted_stock,
                   counted_stock - expected_stock AS variance, shipment_watermark,
                   ledger_revision, recorded_at
            FROM warehouse_counts WHERE event_id = %s
        """, (event_id,)).fetchone()
        if count is None:
            return None
        movements = cur.execute("""
            SELECT event_id, event_kind, sequence, coalesce(delta, -quantity) AS delta
            FROM processed_events
            WHERE warehouse_id = %s AND sku = %s AND sequence <= %s
            ORDER BY sequence LIMIT 100
        """, (count["warehouse_id"], count["sku"], count["shipment_watermark"])).fetchall()
        return {"count": count, "checkpoint_movements": movements, "movement_limit": 100}


def order_status(db: Connection, order_id: str):
    with db.cursor(row_factory=dict_row) as cur:
        return cur.execute("""
            SELECT o.order_id, o.event_id, o.warehouse_id, o.sku, o.quantity AS ordered,
                   coalesce(sum(e.quantity) FILTER (
                       WHERE e.warehouse_id = o.warehouse_id AND e.sku = o.sku
                   ), 0) AS shipped,
                   count(e.event_id) FILTER (
                       WHERE (e.warehouse_id, e.sku) <> (o.warehouse_id, o.sku)
                   ) AS conflicting_shipments
            FROM orders o LEFT JOIN processed_events e
                ON e.order_id = o.order_id AND e.event_kind = 'shipment'
            WHERE o.order_id = %s
            GROUP BY o.order_id
        """, (order_id,)).fetchone()


def propose_correction(db: Connection, event_id: str, justification: str):
    with db.transaction(), db.cursor(row_factory=dict_row) as cur:
        count = count_evidence(db, event_id)
        if count is None:
            raise LookupError("Count not found")
        count = count["count"]
        item = count["warehouse_id"], count["sku"]
        stock, _, revision = lock_item(db, item)
        proposal = cur.execute(
            "SELECT * FROM corrections WHERE count_event_id = %s", (event_id,)
        ).fetchone()
        if proposal is not None:
            if proposal["justification"] != justification:
                raise ValueError("A different correction proposal already exists")
            return proposal
        if not count["variance"] or count["ledger_revision"] != revision or stock != count["expected_stock"]:
            raise ValueError("Correction requires a current finalized count with a stock discrepancy")
        return cur.execute("""
            INSERT INTO corrections (count_event_id, delta, ledger_revision, justification)
            VALUES (%s, %s, %s, %s) RETURNING *
        """, (event_id, count["variance"], revision, justification)).fetchone()


def approve_correction(db: Connection, event_id: str):
    with db.transaction(), db.cursor(row_factory=dict_row) as cur:
        item_row = cur.execute("""
            SELECT c.warehouse_id, c.sku
            FROM corrections r JOIN warehouse_counts c ON c.event_id = r.count_event_id
            WHERE r.count_event_id = %s
        """, (event_id,)).fetchone()
        if item_row is None:
            raise LookupError("Correction proposal not found")
        item = item_row["warehouse_id"], item_row["sku"]
        stock, opening_stock, revision = lock_item(db, item)
        proposal = cur.execute(
            "SELECT * FROM corrections WHERE count_event_id = %s", (event_id,)
        ).fetchone()
        if proposal["approved_at"] is not None:
            return proposal
        if proposal["ledger_revision"] != revision:
            raise ValueError("Ledger changed since proposal. Record a fresh warehouse count.")

        sequence = None
        if opening_stock is not None:
            last, total, pending = db.execute("""
                SELECT coalesce(max(sequence), 0), count(sequence), EXISTS (
                    SELECT 1 FROM warehouse_counts c
                    WHERE c.warehouse_id = %s AND c.sku = %s AND c.expected_stock IS NULL
                )
                FROM processed_events WHERE warehouse_id = %s AND sku = %s
            """, (*item, *item)).fetchone()
            if last != total or pending or last == 2_147_483_647:
                raise ValueError("Complete the movement sequence and pending counts before correcting")
            sequence = last + 1

        delta = proposal["delta"]
        applied_stock = stock + delta
        if not 0 <= applied_stock <= 2_147_483_647:
            raise ValueError("Correction would move stock outside the supported range")
        db.execute("""
            INSERT INTO processed_events (event_id, warehouse_id, sku, quantity, sequence, event_kind, delta)
            VALUES (%s, %s, %s, %s, %s, 'correction', %s)
        """, (f"correction:{event_id}", *item, abs(delta), sequence, delta))
        db.execute("""
            UPDATE inventory SET stock = %s, revision = revision + 1
            WHERE warehouse_id = %s AND sku = %s
        """, (applied_stock, *item))
        return cur.execute("""
            UPDATE corrections SET approved_at = now(), applied_stock = %s, applied_sequence = %s
            WHERE count_event_id = %s RETURNING *
        """, (applied_stock, sequence, event_id)).fetchone()
