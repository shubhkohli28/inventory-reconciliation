from dataclasses import dataclass

from psycopg import Connection

from inventory.events import Shipment, WarehouseCount


@dataclass(frozen=True)
class ShipmentResult:
    applied: bool
    stock: int


@dataclass(frozen=True)
class CountResult:
    recorded: bool
    expected_stock: int
    counted_stock: int

    @property
    def variance(self) -> int:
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
                expected_stock INTEGER NOT NULL CHECK (expected_stock >= 0),
                counted_stock INTEGER NOT NULL CHECK (counted_stock >= 0),
                recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                FOREIGN KEY (warehouse_id, sku) REFERENCES inventory (warehouse_id, sku)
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


def apply_shipment(db: Connection, shipment: Shipment) -> ShipmentResult:
    item = shipment.warehouse_id, shipment.sku
    details = *item, shipment.quantity

    # The event record and stock change must commit or roll back together.
    with db.transaction():
        inserted = db.execute("""
            INSERT INTO processed_events (event_id, warehouse_id, sku, quantity)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            RETURNING event_id
        """, (shipment.event_id, *details)).fetchone()

        if inserted:
            updated = db.execute("""
                UPDATE inventory
                SET stock = stock - %s
                WHERE warehouse_id = %s AND sku = %s AND stock >= %s
                RETURNING stock
            """, (shipment.quantity, *item, shipment.quantity)).fetchone()
            if updated is None:
                raise ValueError("Inventory item is missing or has insufficient stock")
            return ShipmentResult(applied=True, stock=updated[0])

        previous = db.execute("""
            SELECT warehouse_id, sku, quantity
            FROM processed_events WHERE event_id = %s
        """, (shipment.event_id,)).fetchone()
        if previous != details:
            raise ValueError(f"Event ID {shipment.event_id} already has different contents")

        stock = db.execute("""
            SELECT stock FROM inventory WHERE warehouse_id = %s AND sku = %s
        """, item).fetchone()
        if stock is None:
            raise ValueError("Previously processed shipment refers to a missing inventory item")
        return ShipmentResult(applied=False, stock=stock[0])


def reconcile_count(db: Connection, count: WarehouseCount) -> CountResult:
    item = count.warehouse_id, count.sku
    with db.transaction():
        # Serialize the comparison with shipment deductions for this item.
        row = db.execute("""
            SELECT stock FROM inventory
            WHERE warehouse_id = %s AND sku = %s
            FOR UPDATE
        """, item).fetchone()
        if row is None:
            raise ValueError("Warehouse count refers to an unknown inventory item")

        inserted = db.execute("""
            INSERT INTO warehouse_counts
                (event_id, warehouse_id, sku, expected_stock, counted_stock)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            RETURNING event_id
        """, (count.event_id, *item, row[0], count.counted_stock)).fetchone()
        if inserted:
            return CountResult(True, row[0], count.counted_stock)

        previous = db.execute("""
            SELECT warehouse_id, sku, counted_stock, expected_stock
            FROM warehouse_counts WHERE event_id = %s
        """, (count.event_id,)).fetchone()
        if previous is None or previous[:3] != (*item, count.counted_stock):
            raise ValueError(f"Count event ID {count.event_id} already has different contents")
        return CountResult(False, previous[3], previous[2])
