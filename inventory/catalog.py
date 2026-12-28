"""Provision an immutable opening catalog before ingest or replay."""

import json
import os
import sys

import psycopg

from inventory.store import LOCAL_DATABASE_URL, prepare_demo


def provision(db, rows):
    with db.transaction():
        for row in rows:
            item = row["warehouse_id"], row["sku"]
            stock = row["stock"]
            if not all(isinstance(v, str) and v.strip() for v in item):
                raise ValueError("Invalid warehouse or SKU")
            if type(stock) is not int or not 0 <= stock <= 2147483647:
                raise ValueError("Invalid opening stock")
            db.execute(
                """
                INSERT INTO inventory (warehouse_id, sku, stock)
                VALUES (%s, %s, %s) ON CONFLICT DO NOTHING
            """,
                (*item, stock),
            )
            original = db.execute(
                """
                SELECT stock, revision FROM inventory WHERE warehouse_id=%s AND sku=%s FOR UPDATE
            """,
                item,
            ).fetchone()
            if original != (stock, 0):
                raise ValueError(f"Conflicting or active inventory for {item}")


if __name__ == "__main__":
    with psycopg.connect(os.getenv("DATABASE_URL", LOCAL_DATABASE_URL), autocommit=True) as db:
        prepare_demo(db)
        provision(db, json.load(sys.stdin))
