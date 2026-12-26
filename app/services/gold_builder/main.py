"""Rebuild gold_pair_minute from silver, check it, then publish it, all in one transaction.

    uv run python -m services.gold_builder.main                   # one run
    uv run python -m services.gold_builder.main --every-sec 30    # keep running next to ingest

The SQL is in ./sql. Readers see the old gold until the new one has passed the check.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import duckdb

from connections.lake import LakeConfig, connect
from logs import setup_logging

SQL = Path(__file__).parent / "sql"
CREATE_TABLE = (SQL / "create_table.sql").read_text()
GOLD_SELECT = (SQL / "gold_pair_minute.sql").read_text()
CHECK_GOLD = (SQL / "check_gold.sql").read_text()


def create_table(db: duckdb.DuckDBPyConnection) -> None:
    db.execute(CREATE_TABLE)


def refresh_gold(db: duckdb.DuckDBPyConnection) -> tuple[int, int]:
    """Return (trades read, gold rows written). Raises and keeps the old gold if gold and silver disagree."""
    db.execute("BEGIN")
    try:
        db.execute("DELETE FROM lake.gold_pair_minute")
        db.execute(f"INSERT INTO lake.gold_pair_minute BY NAME {GOLD_SELECT}")
        # Same transaction = same silver snapshot, even while ingest keeps committing new batches.
        mismatches = db.execute(CHECK_GOLD).fetchall()
        if mismatches:
            raise ValueError(f"gold != silver for {len(mismatches)} pair-days, first: {mismatches[0]}")
        counts = db.execute(
            "SELECT coalesce(sum(trade_count), 0)::BIGINT, count(*) FROM lake.gold_pair_minute").fetchone()
    except BaseException:
        db.execute("ROLLBACK")
        raise
    db.execute("COMMIT")  # outside the try: a failed commit has already ended the transaction
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild gold_pair_minute from silver")
    parser.add_argument("--every-sec", type=float, default=0,
                        help="repeat, waiting N seconds between runs; 0 = run once (default: %(default)s)")
    args = parser.parse_args()
    setup_logging()
    db = connect(LakeConfig.from_env())
    create_table(db)
    while True:
        started = time.monotonic()
        try:
            trades, rows = refresh_gold(db)
            print(f"gold refreshed in {time.monotonic() - started:.2f} s: {trades} silver trades -> {rows} rows, "
                  "matches silver", flush=True)
        except duckdb.TransactionException as conflict:  # e.g. compaction rewrote gold's files meanwhile
            if not args.every_sec:
                raise
            print(f"gold not refreshed, the old one stays until the next run: {conflict}", flush=True)
        if not args.every_sec:
            return
        time.sleep(args.every_sec)


if __name__ == "__main__":
    main()
