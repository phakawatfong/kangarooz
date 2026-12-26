"""Write one batch of trades to the lake exactly once: bronze + silver + ledger in a single transaction.

The SQL is in ./sql.
"""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb
import pyarrow as pa

SQL = Path(__file__).parent / "sql"
CREATE_TABLES = (SQL / "create_tables.sql").read_text()
INSERT_BRONZE = (SQL / "insert_bronze.sql").read_text()
INSERT_SILVER = (SQL / "insert_silver.sql").read_text()

OWN_TABLES = ("bronze_fx_trade", "silver_fx_trade", "ingest_batch")

log = logging.getLogger(__name__)


def create_tables(db: duckdb.DuckDBPyConnection) -> None:
    db.execute(CREATE_TABLES)


def flush_inlined_rows(db: duckdb.DuckDBPyConnection) -> None:
    """Move small batches from the catalog to Parquet files. Only this service's tables: a lake-wide flush also
    rewrites gold, and whichever of the two commits last fails with a conflict."""
    for table in OWN_TABLES:
        db.execute("CALL ducklake_flush_inlined_data('lake', table_name => ?)", [table])


def write_batch(db: duckdb.DuckDBPyConnection, batch_id: int, incoming: pa.Table) -> bool:
    """Land one micro-batch in bronze + silver + the ledger, atomically. False = batch_id already landed."""
    db.register("incoming", incoming)
    db.execute("BEGIN")
    try:
        if db.execute("SELECT 1 FROM lake.ingest_batch WHERE batch_id = ?", [batch_id]).fetchone():
            db.execute("ROLLBACK")
            log.debug("batch %d: already in the ledger, skipped", batch_id)
            return False
        db.execute(INSERT_BRONZE, [batch_id])
        silver_rows = db.execute(INSERT_SILVER).fetchone()[0]
        db.execute("INSERT INTO lake.ingest_batch VALUES (?, ?, now())", [batch_id, incoming.num_rows])
        db.execute("COMMIT")
        log.debug("batch %d: bronze +%d, silver +%d (%d duplicates dropped)",
                  batch_id, incoming.num_rows, silver_rows, incoming.num_rows - silver_rows)
        return True
    except BaseException:
        db.execute("ROLLBACK")
        raise
    finally:
        db.unregister("incoming")
