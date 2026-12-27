"""Reads a table through the catalog with DuckDB, as an independent check.

uv run --with duckdb dev/iceberg-check.py shop.totals [--upsert]
"""

import sys

import duckdb

table, upsert = sys.argv[1], "--upsert" in sys.argv
db = duckdb.connect()
db.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs")
db.execute(
    "ATTACH 'dev' AS lake (TYPE iceberg, ENDPOINT 'http://127.0.0.1:18181/catalog', AUTHORIZATION_TYPE 'none')"
)
db.execute(f"CREATE TEMP TABLE t AS SELECT * FROM lake.{table}")
print("DuckDB", duckdb.__version__)
unique = "customer" if upsert else "(_task, _checkpoint, _row)"
rows, distinct = db.sql(f"SELECT count(*), count(DISTINCT {unique}) FROM t").fetchall()[0]
print(f"{rows} rows, {rows - distinct} duplicates")
if rows != distinct:
    raise SystemExit("unexpected duplicate rows")
# A table with one row per change has the current state in the newest row of each key.
latest = "" if upsert else "QUALIFY row_number() OVER (PARTITION BY customer ORDER BY _checkpoint DESC, _row DESC) = 1"
print(
    db.sql(f"""
    WITH latest AS (SELECT * FROM t {latest})
    SELECT count(*) AS customers, sum(orders) AS orders, sum(amount_cents) / 100 AS amount FROM latest
    """)
)
