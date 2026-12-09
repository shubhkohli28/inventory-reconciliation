from dataclasses import dataclass

from psycopg import Connection

from inventory.events import Shipment, WarehouseCount


@dataclass(frozen=True)
class ShipmentResult:
    applied: bool
    stock: int
    reconciled_counts: int = 0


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
                CHECK (sequence_opening_stock >= 0)
        """)
        db.execute("""
            ALTER TABLE processed_events
            ADD COLUMN IF NOT EXISTS sequence INTEGER CHECK (sequence > 0)
        """)
        db.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS processed_events_item_sequence
            ON processed_events (warehouse_id, sku, sequence) WHERE sequence IS NOT NULL
        """)
        db.execute("""
            ALTER TABLE warehouse_counts
                ADD COLUMN IF NOT EXISTS shipment_watermark INTEGER CHECK (shipment_watermark >= 0),
                ALTER COLUMN expected_stock DROP NOT NULL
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


def lock_item(db: Connection, item: tuple[str, str]) -> tuple[int, int | None]:
    row = db.execute("""
        SELECT stock, sequence_opening_stock FROM inventory
        WHERE warehouse_id = %s AND sku = %s FOR UPDATE
    """, item).fetchone()
    if row is None:
        raise ValueError("Unknown inventory item")
    return row


def start_sequence(db: Connection, item: tuple[str, str], stock: int) -> int:
    db.execute("""
        UPDATE inventory SET sequence_opening_stock = %s
        WHERE warehouse_id = %s AND sku = %s
    """, (stock, *item))
    return stock


def finalize_ready_counts(db: Connection, item: tuple[str, str], opening_stock: int) -> int:
    # Uniqueness and positive sequence numbers make a full prefix detectable by its size.
    updated = db.execute("""
        WITH ready AS (
            SELECT c.event_id, %s - shipments.quantity AS expected
            FROM warehouse_counts AS c
            CROSS JOIN LATERAL (
                SELECT count(*) AS received, coalesce(sum(e.quantity), 0) AS quantity
                FROM processed_events AS e
                WHERE e.warehouse_id = c.warehouse_id AND e.sku = c.sku
                    AND e.sequence <= c.shipment_watermark
            ) AS shipments
            WHERE c.warehouse_id = %s AND c.sku = %s AND c.expected_stock IS NULL
                AND shipments.received = c.shipment_watermark
        )
        UPDATE warehouse_counts AS c SET expected_stock = ready.expected
        FROM ready WHERE c.event_id = ready.event_id
    """, (opening_stock, *item))
    return updated.rowcount


def apply_shipment(db: Connection, shipment: Shipment) -> ShipmentResult:
    item = shipment.warehouse_id, shipment.sku
    details = *item, shipment.quantity, shipment.sequence

    # The event record and stock change must commit or roll back together.
    with db.transaction():
        stock, opening_stock = lock_item(db, item)
        inserted = db.execute("""
            INSERT INTO processed_events (event_id, warehouse_id, sku, quantity, sequence)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
        """, (shipment.event_id, *details)).fetchone()

        if inserted:
            if shipment.sequence is None and opening_stock is not None:
                raise ValueError("This item requires a sequence on new shipments")
            if shipment.sequence is not None and opening_stock is None:
                opening_stock = start_sequence(db, item, stock)
            updated = db.execute("""
                UPDATE inventory
                SET stock = stock - %s
                WHERE warehouse_id = %s AND sku = %s AND stock >= %s
                RETURNING stock
            """, (shipment.quantity, *item, shipment.quantity)).fetchone()
            if updated is None:
                raise ValueError("Inventory item is missing or has insufficient stock")
            reconciled = 0
            if opening_stock is not None:
                reconciled = finalize_ready_counts(db, item, opening_stock)
            return ShipmentResult(True, updated[0], reconciled)

        previous = db.execute("""
            SELECT warehouse_id, sku, quantity, sequence
            FROM processed_events WHERE event_id = %s
        """, (shipment.event_id,)).fetchone()
        if previous != details:
            raise ValueError(f"Event ID {shipment.event_id} already has different contents")

        return ShipmentResult(applied=False, stock=stock)


def reconcile_count(db: Connection, count: WarehouseCount) -> CountResult:
    item = count.warehouse_id, count.sku
    with db.transaction():
        stock, opening_stock = lock_item(db, item)
        expected = stock if count.shipment_watermark is None else None

        inserted = db.execute("""
            INSERT INTO warehouse_counts
                (event_id, warehouse_id, sku, expected_stock, counted_stock, shipment_watermark)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
        """, (count.event_id, *item, expected, count.counted_stock, count.shipment_watermark)).fetchone()
        if inserted and count.shipment_watermark is not None:
            if opening_stock is None:
                opening_stock = start_sequence(db, item, stock)
            finalize_ready_counts(db, item, opening_stock)

        previous = db.execute("""
            SELECT warehouse_id, sku, counted_stock, shipment_watermark, expected_stock
            FROM warehouse_counts WHERE event_id = %s
        """, (count.event_id,)).fetchone()
        if previous is None or previous[:4] != (*item, count.counted_stock, count.shipment_watermark):
            raise ValueError(f"Count event ID {count.event_id} already has different contents")
        return CountResult(inserted is not None, previous[4], previous[2])
