from dataclasses import dataclass

from psycopg import Connection

from inventory.events import Order, Receipt, Shipment, WarehouseCount

LOCAL_DATABASE_URL = "postgresql://inventory:inventory-local@127.0.0.1:15432/inventory"


@dataclass(frozen=True)
class ShipmentResult:
    applied: bool
    stock: int
    reconciled_counts: int = 0
    pending: bool = False


@dataclass(frozen=True)
class CountResult:
    recorded: bool
    expected_stock: int | None
    counted_stock: int

    @property
    def variance(self) -> int | None:
        if self.expected_stock is None:
            return None
        return self.counted_stock - self.expected_stock


def prepare_demo(db: Connection) -> None:
    with db.transaction():
        # Serialize DDL only. Live writers serialize on individual inventory rows.
        db.execute("SELECT pg_advisory_xact_lock(48266925, 1)")
        db.execute("""
            CREATE TABLE IF NOT EXISTS dead_letters (
                topic TEXT NOT NULL, partition_id INTEGER NOT NULL, offset_id BIGINT NOT NULL,
                message_key BYTEA, payload BYTEA, reason TEXT NOT NULL,
                rejected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (topic, partition_id, offset_id)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS inventory (
                warehouse_id TEXT NOT NULL,
                sku TEXT NOT NULL,
                stock INTEGER NOT NULL CHECK (stock >= 0),
                PRIMARY KEY (warehouse_id, sku)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id TEXT PRIMARY KEY,
                warehouse_id TEXT NOT NULL,
                sku TEXT NOT NULL,
                quantity INTEGER NOT NULL CHECK (quantity > 0)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS warehouse_counts (
                event_id TEXT PRIMARY KEY,
                warehouse_id TEXT NOT NULL,
                sku TEXT NOT NULL,
                expected_stock INTEGER CHECK (expected_stock >= 0),
                counted_stock INTEGER NOT NULL CHECK (counted_stock >= 0),
                recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                FOREIGN KEY (warehouse_id, sku) REFERENCES inventory (warehouse_id, sku)
            )
        """)
        db.execute("""
            ALTER TABLE inventory
            ADD COLUMN IF NOT EXISTS sequence_opening_stock INTEGER
                CHECK (sequence_opening_stock >= 0),
            ADD COLUMN IF NOT EXISTS revision BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS applied_through INTEGER
        """)
        db.execute("""
            ALTER TABLE processed_events
            ADD COLUMN IF NOT EXISTS sequence INTEGER CHECK (sequence > 0),
            ADD COLUMN IF NOT EXISTS delta INTEGER,
            ADD COLUMN IF NOT EXISTS applied BOOLEAN NOT NULL DEFAULT TRUE,
            ADD COLUMN IF NOT EXISTS event_kind TEXT NOT NULL DEFAULT 'shipment',
            ADD COLUMN IF NOT EXISTS order_id TEXT
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS outbox (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                event_kind TEXT NOT NULL,
                event_id TEXT NOT NULL,
                payload JSONB NOT NULL,
                published_at TIMESTAMPTZ,
                UNIQUE (event_kind, event_id)
            )
        """)
        db.execute("""
            CREATE INDEX IF NOT EXISTS outbox_unpublished
            ON outbox (id) WHERE published_at IS NULL
        """)
        db.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS processed_events_item_sequence
            ON processed_events (warehouse_id, sku, sequence) WHERE sequence IS NOT NULL
        """)
        db.execute("""
            ALTER TABLE warehouse_counts
                ADD COLUMN IF NOT EXISTS shipment_watermark INTEGER CHECK (shipment_watermark >= 0),
                ADD COLUMN IF NOT EXISTS ledger_revision BIGINT,
                DROP CONSTRAINT IF EXISTS warehouse_counts_expected_stock_check,
                ALTER COLUMN expected_stock DROP NOT NULL
        """)
        db.execute("""
            CREATE INDEX IF NOT EXISTS unresolved_counts
            ON warehouse_counts (warehouse_id, sku) WHERE expected_stock IS NULL
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                event_id TEXT UNIQUE NOT NULL,
                warehouse_id TEXT NOT NULL,
                sku TEXT NOT NULL,
                quantity INTEGER NOT NULL CHECK (quantity > 0),
                FOREIGN KEY (warehouse_id, sku) REFERENCES inventory (warehouse_id, sku)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS corrections (
                count_event_id TEXT PRIMARY KEY REFERENCES warehouse_counts (event_id),
                delta INTEGER NOT NULL CHECK (delta <> 0),
                ledger_revision BIGINT NOT NULL,
                justification TEXT NOT NULL,
                proposed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                approved_at TIMESTAMPTZ,
                applied_stock INTEGER,
                applied_sequence INTEGER
            )
        """)
        db.execute("""
            CREATE OR REPLACE VIEW inventory_discrepancies AS
            SELECT event_id, warehouse_id, sku, expected_stock, counted_stock,
                   counted_stock - expected_stock AS variance, recorded_at
            FROM warehouse_counts
            WHERE counted_stock <> expected_stock
        """)
        db.execute("""
            INSERT INTO inventory (warehouse_id, sku, stock)
            VALUES ('WH-01', 'SKU-001', 10)
            ON CONFLICT DO NOTHING
        """)


def lock_item(db: Connection, item: tuple[str, str]) -> tuple[int, int | None, int]:
    row = db.execute("""
        SELECT stock, sequence_opening_stock, revision FROM inventory
        WHERE warehouse_id = %s AND sku = %s FOR UPDATE
    """, item).fetchone()
    if row is None:
        raise ValueError("Unknown inventory item")
    return row


def start_sequence(db: Connection, item: tuple[str, str], stock: int) -> int:
    db.execute("""
        UPDATE inventory SET sequence_opening_stock = %s, applied_through = 0
        WHERE warehouse_id = %s AND sku = %s
    """, (stock, *item))
    return stock


def finalize_ready_counts(
    db: Connection, item: tuple[str, str], opening_stock: int, revision: int
) -> int:
    # Uniqueness and positive sequence numbers make a full prefix detectable by its size.
    updated = db.execute("""
        WITH ready AS (
            SELECT c.event_id, %s + movements.delta AS expected
            FROM warehouse_counts AS c
            CROSS JOIN LATERAL (
                SELECT count(*) AS received, coalesce(sum(coalesce(e.delta, -e.quantity)), 0) AS delta
                FROM processed_events AS e
                WHERE e.warehouse_id = c.warehouse_id AND e.sku = c.sku
                    AND e.sequence <= c.shipment_watermark AND e.applied
            ) AS movements
            WHERE c.warehouse_id = %s AND c.sku = %s AND c.expected_stock IS NULL
                AND movements.received = c.shipment_watermark
        )
        UPDATE warehouse_counts AS c SET expected_stock = ready.expected, ledger_revision = %s
        FROM ready WHERE c.event_id = ready.event_id
    """, (opening_stock, *item, revision))
    return updated.rowcount


def apply_shipment(db: Connection, shipment: Shipment) -> ShipmentResult:
    return apply_movement(db, shipment)


def drain_movements(db: Connection, item: tuple[str, str], stock: int, revision: int) -> tuple[int, int]:
    cursor = db.execute("""
        SELECT applied_through FROM inventory WHERE warehouse_id = %s AND sku = %s
    """, item).fetchone()[0]
    if cursor is None:
        # Older databases sometimes already applied later sequences. Preserve their balances.
        cursor = db.execute("""
            WITH ordered AS (
                SELECT sequence, row_number() OVER (ORDER BY sequence) AS position
                FROM processed_events
                WHERE warehouse_id = %s AND sku = %s AND sequence IS NOT NULL AND applied
            )
            SELECT coalesce(min(position) FILTER (WHERE sequence <> position) - 1, count(*))
            FROM ordered
        """, item).fetchone()[0]

    while cursor < 2_147_483_647:
        movement = db.execute("""
            SELECT event_id, coalesce(delta, -quantity), applied
            FROM processed_events WHERE warehouse_id = %s AND sku = %s AND sequence = %s
        """, (*item, cursor + 1)).fetchone()
        if movement is None:
            break
        event_id, delta, applied = movement
        if not applied:
            if not 0 <= stock + delta <= 2_147_483_647:
                break
            stock += delta
            revision += 1
            db.execute("UPDATE processed_events SET applied = TRUE WHERE event_id = %s", (event_id,))
        cursor += 1
    db.execute("""
        UPDATE inventory SET stock = %s, revision = %s, applied_through = %s
        WHERE warehouse_id = %s AND sku = %s
    """, (stock, revision, cursor, *item))
    return stock, revision


def apply_movement(db: Connection, event: Shipment | Receipt) -> ShipmentResult:
    item = event.warehouse_id, event.sku
    kind, delta, order_id = (
        ("shipment", -event.quantity, event.order_id) if isinstance(event, Shipment)
        else ("receipt", event.quantity, None)
    )
    details = *item, event.quantity, event.sequence, kind, delta, order_id

    # The event record and stock change must commit or roll back together.
    with db.transaction():
        stock, opening_stock, revision = lock_item(db, item)
        inserted = db.execute("""
            INSERT INTO processed_events
                (event_id, warehouse_id, sku, quantity, sequence, event_kind, delta, order_id, applied)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
        """, (event.event_id, *details, event.sequence is None)).fetchone()

        if inserted:
            if event.sequence is None and opening_stock is not None:
                raise ValueError("This item requires a sequence on new movements")
            if event.sequence is not None and opening_stock is None:
                opening_stock = start_sequence(db, item, stock)
            if event.sequence is not None:
                stock, revision = drain_movements(db, item, stock, revision)
                applied = db.execute(
                    "SELECT applied FROM processed_events WHERE event_id = %s", (event.event_id,)
                ).fetchone()[0]
                reconciled = finalize_ready_counts(db, item, opening_stock, revision)
                return ShipmentResult(applied, stock, reconciled, pending=not applied)
            updated = db.execute("""
                UPDATE inventory
                SET stock = stock + %s, revision = revision + 1
                WHERE warehouse_id = %s AND sku = %s AND stock::bigint + %s BETWEEN 0 AND 2147483647
                RETURNING stock
            """, (delta, *item, delta)).fetchone()
            if updated is None:
                raise ValueError("Inventory item is missing or has insufficient stock")
            return ShipmentResult(True, updated[0])

        previous = db.execute("""
            SELECT warehouse_id, sku, quantity, sequence, event_kind, coalesce(delta, -quantity), order_id, applied
            FROM processed_events WHERE event_id = %s
        """, (event.event_id,)).fetchone()
        if previous is None or previous[:-1] != details:
            raise ValueError(f"Event ID {event.event_id} already has different contents")

        return ShipmentResult(applied=False, stock=stock, pending=not previous[-1])


def record_order(db: Connection, order: Order) -> bool:
    details = order.order_id, order.event_id, order.warehouse_id, order.sku, order.quantity
    with db.transaction():
        lock_item(db, (order.warehouse_id, order.sku))
        inserted = db.execute("""
            INSERT INTO orders (order_id, event_id, warehouse_id, sku, quantity)
            VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING order_id
        """, details).fetchone()
        if inserted:
            return True
        previous = db.execute("""
            SELECT order_id, event_id, warehouse_id, sku, quantity FROM orders WHERE order_id = %s
        """, (order.order_id,)).fetchone()
        if previous != details:
            raise ValueError(f"Order ID or event ID already has different contents: {order.order_id}")
        return False


def reconcile_count(db: Connection, count: WarehouseCount) -> CountResult:
    item = count.warehouse_id, count.sku
    with db.transaction():
        stock, opening_stock, revision = lock_item(db, item)
        expected = stock if count.shipment_watermark is None else None

        inserted = db.execute("""
            INSERT INTO warehouse_counts
                (event_id, warehouse_id, sku, expected_stock, counted_stock, shipment_watermark, ledger_revision)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
        """, (
            count.event_id, *item, expected, count.counted_stock,
            count.shipment_watermark, revision if expected is not None else None,
        )).fetchone()
        if inserted and count.shipment_watermark is not None:
            if opening_stock is None:
                opening_stock = start_sequence(db, item, stock)
            finalize_ready_counts(db, item, opening_stock, revision)

        previous = db.execute("""
            SELECT warehouse_id, sku, counted_stock, shipment_watermark, expected_stock
            FROM warehouse_counts WHERE event_id = %s
        """, (count.event_id,)).fetchone()
        if previous is None or previous[:4] != (*item, count.counted_stock, count.shipment_watermark):
            raise ValueError(f"Count event ID {count.event_id} already has different contents")
        return CountResult(inserted is not None, previous[4], previous[2])
