"""Gold on a local lake: exact numbers, late trades, stable reruns, and no publishing when the check fails."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import duckdb
import pytest

from connections.lake import LakeConfig, connect
from services.gold_builder import main as gold
from services.lake_ingest.land_batch import create_tables, flush_inlined_rows

MINUTE = datetime(2026, 10, 17, 9, 0, tzinfo=timezone.utc)


@pytest.fixture
def db(tmp_path):
    db = connect(LakeConfig(catalog=str(tmp_path / "meta.ducklake"), data_path=str(tmp_path / "data") + "/",
                            inlining_row_limit=100, s3_endpoint=None, s3_region=None, s3_key_id=None,
                            s3_secret=None, s3_use_ssl=False, s3_url_style="path"))
    create_tables(db)
    gold.create_table(db)
    return db


def _trade(db, trade_id: str, second: float, rate: str, amount: str, pair: str = "USD/THB") -> None:
    db.execute("INSERT INTO lake.silver_fx_trade VALUES (?, 'U1', ?, 'BUY', ?, ?, ?, now())",
               [trade_id, pair, Decimal(rate), Decimal(amount), MINUTE + timedelta(seconds=second)])


def _gold(db, columns: str = "open, high, low, close, vwap, volume, quote_volume, trade_count") -> list[tuple]:
    return db.execute(f"SELECT {columns} FROM lake.gold_pair_minute ORDER BY currency_pair, minute").fetchall()


def test_ohlc_and_vwap_match_hand_computed_values(db):
    _trade(db, "a", 10, "33.5", "5000")
    _trade(db, "b", 20, "34", "1000")
    _trade(db, "c", 30, "33", "4000")
    assert gold.refresh_gold(db) == (3, 1)
    # quote volume = 167,500 + 34,000 + 132,000 = 333,500; VWAP = 333,500 / 10,000
    assert _gold(db) == [tuple(map(Decimal, ("33.5", "34", "33", "33", "33.35", "10000", "333500"))) + (3,)]


def test_one_row_per_pair_and_minute(db):
    _trade(db, "a", 59.999, "33", "1")
    _trade(db, "b", 60, "34", "1")
    _trade(db, "c", 60, "1.1", "1", pair="EUR/USD")
    gold.refresh_gold(db)
    assert _gold(db, "currency_pair, epoch(minute)::BIGINT, open") == [
        ("EUR/USD", int(MINUTE.timestamp()) + 60, Decimal("1.1")),
        ("USD/THB", int(MINUTE.timestamp()), Decimal("33")),
        ("USD/THB", int(MINUTE.timestamp()) + 60, Decimal("34"))]


def test_late_trade_corrects_a_minute_that_was_already_published(db):
    _trade(db, "a", 10, "33", "1000")
    gold.refresh_gold(db)
    _trade(db, "late", 5, "32", "1000")
    gold.refresh_gold(db)
    assert _gold(db, "open, low, vwap, trade_count") == [(Decimal("32"), Decimal("32"), Decimal("32.5"), 2)]


def test_trades_in_the_same_millisecond_are_ordered_by_trade_id(db):
    for trade_id, rate in (("m", "2"), ("z", "3"), ("a", "1")):
        _trade(db, trade_id, 10, rate, "1")
    gold.refresh_gold(db)
    assert _gold(db, "open, close") == [(Decimal("1"), Decimal("3"))]


def test_failed_check_keeps_the_old_gold(db, monkeypatch):
    _trade(db, "a", 10, "33", "1000")
    gold.refresh_gold(db)
    everything = "* REPLACE (epoch_ms(minute) AS minute, epoch_ms(refreshed_at) AS refreshed_at)"
    before = _gold(db, everything)
    _trade(db, "b", 20, "34", "1000")
    monkeypatch.setattr(gold, "GOLD_SELECT", gold.GOLD_SELECT.replace(
        "FROM lake.silver_fx_trade", "FROM lake.silver_fx_trade WHERE trade_id <> 'b'"))
    with pytest.raises(ValueError, match="gold != silver for 1 pair-days"):
        gold.refresh_gold(db)
    assert _gold(db, everything) == before


def _refresh_while(db, other_work) -> None:
    """Refresh gold with other_work committing on a second connection in the middle of the transaction."""
    class Interrupted:
        def execute(self, sql, *args):
            if sql == "COMMIT":
                other_work(db.cursor())
            return db.execute(sql, *args)

    gold.refresh_gold(Interrupted())


def test_ingest_flush_does_not_collide_with_a_gold_refresh(db):
    _trade(db, "a", 10, "33", "1000")
    gold.refresh_gold(db)
    _refresh_while(db, flush_inlined_rows)
    assert _gold(db, "trade_count") == [(1,)]


def test_a_conflicting_commit_keeps_the_old_gold_and_the_next_run_recovers(db):
    _trade(db, "a", 10, "33", "1000")
    gold.refresh_gold(db)
    _trade(db, "b", 20, "34", "1000")
    with pytest.raises(duckdb.TransactionException, match="conflict"):
        _refresh_while(db, lambda other: other.execute("CALL ducklake_flush_inlined_data('lake')"))
    assert _gold(db, "trade_count") == [(1,)]
    gold.refresh_gold(db)
    assert _gold(db, "trade_count") == [(2,)]
