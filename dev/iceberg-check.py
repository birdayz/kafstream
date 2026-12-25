"""Reads a table through the catalog with DuckDB and checks that every row is there exactly once.

uv run --with duckdb dev/iceberg-check.py shop.totals
"""

import sys

import duckdb

table = sys.argv[1]
db = duckdb.connect()
db.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs")
db.execute(
    "ATTACH 'dev' AS lake (TYPE iceberg, ENDPOINT 'http://127.0.0.1:18181/catalog', AUTHORIZATION_TYPE 'none')"
)
db.execute(f"CREATE TEMP TABLE t AS SELECT * FROM lake.{table}")
print(db.sql("DESCRIBE t"))
rows, distinct = db.sql("SELECT count(*), count(DISTINCT (_partition, _offset)) FROM t").fetchone()
print(f"{rows} rows, {rows - distinct} duplicates")
print(
    db.sql("""
    WITH latest AS (
        SELECT * FROM t QUALIFY row_number() OVER (PARTITION BY _key ORDER BY _offset DESC) = 1
    )
    SELECT count(*) AS customers, sum(orders) AS orders, sum(amount_cents) / 100 AS amount FROM latest
    """)
)
