"""Baselines on a local lake: the learned share, and the versions that must not be published."""

from collections.abc import Iterable
from datetime import datetime, timedelta, timezone

import pytest

from connections.lake import LakeConfig, connect
from contracts.message_format import BASELINE_SCHEMA, decode, encode
from services.baseline_builder.main import learn_shares
from services.lake_ingest.land_batch import create_tables

NOW = datetime(2026, 12, 30, 9, 0, tzinfo=timezone.utc)
HISTORY_END = NOW - timedelta(minutes=2)


@pytest.fixture
def db(tmp_path):
    db = connect(LakeConfig(catalog=str(tmp_path / "meta.ducklake"), data_path=str(tmp_path / "data") + "/",
                            inlining_row_limit=100, s3_endpoint=None, s3_region=None, s3_key_id=None,
                            s3_secret=None, s3_use_ssl=False, s3_url_style="path"))
    create_tables(db)
    return db


def _trades(db, user: str, per_window: int, windows: Iterable[int]) -> None:
    """per_window trades by user in each 10 s window; window 0 is the newest one the job may read."""
    db.execute("""INSERT INTO lake.silver_fx_trade
                  SELECT uuid()::VARCHAR, ?, 'USD/THB', 'BUY', 33, 1, ?::TIMESTAMPTZ - to_seconds(10 * w + 5), now()
                  FROM unnest(?::INTEGER[]) AS windows(w), range(?)""",
               [user, HISTORY_END, list(windows), per_window])


def test_share_is_the_usual_one_whatever_a_burst_does(db):
    _trades(db, "BUSY", 60, range(40))
    _trades(db, "REST", 40, range(40))
    _trades(db, "BURST", 400, range(5))  # 5 of 40 windows, so its usual share is 0
    _trades(db, "BUSY", 900, range(-12, 0))  # the newest 2 minutes are still filling
    _trades(db, "BUSY", 900, range(360, 370))  # older than the history
    baseline = learn_shares(db, NOW)
    assert baseline["user_share"] == {"BUSY": 0.6, "REST": 0.4}
    assert baseline["effective_from"] == NOW + timedelta(minutes=1)
    assert decode(encode(baseline, BASELINE_SCHEMA), BASELINE_SCHEMA) == baseline


def test_too_little_history_is_not_published(db):
    with pytest.raises(ValueError, match="only 0 windows"):
        learn_shares(db, NOW)
    _trades(db, "U1", 10, range(29))
    with pytest.raises(ValueError, match="only 29 windows"):
        learn_shares(db, NOW)


def test_shares_above_the_whole_market_are_not_published(db):
    # Any two of the three users share each window, so each one's median is a half: 1.5 markets in total.
    for user, absent in (("A", 0), ("B", 1), ("C", 2)):
        _trades(db, user, 10, [w for w in range(60) if w % 3 != absent])
    with pytest.raises(ValueError, match="add up to 1.50"):
        learn_shares(db, NOW)
