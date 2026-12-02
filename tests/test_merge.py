from datetime import datetime
from decimal import Decimal

from cdc.merge import apply_batch, live_rows
from cdc.stream import EVENT_SCHEMA

T = datetime(2026, 6, 1, 9, 0, 0)


def ev(spark, rows):
    return spark.createDataFrame(
        [
            (f"e{i}", k, op, seq, T, None if bal is None else Decimal(str(bal)), "OPEN", "t")
            for i, (k, op, seq, bal) in enumerate(rows)
        ],
        EVENT_SCHEMA,
    )


def state_dict(df):
    return {r.account_id: (r.seq, r.op, None if r.balance is None else float(r.balance)) for r in df.collect()}


def test_highest_seq_wins_within_batch(spark):
    out = apply_batch(None, ev(spark, [("A1", "u", 5, 50), ("A1", "c", 1, 10), ("A1", "u", 3, 30)]))
    assert state_dict(out) == {"A1": (5, "u", 50.0)}


def test_late_older_event_does_not_overwrite(spark):
    s1 = apply_batch(None, ev(spark, [("A1", "u", 7, 70)]))
    s2 = apply_batch(s1, ev(spark, [("A1", "u", 4, 40)]))  # arrives late
    assert state_dict(s2)["A1"] == (7, "u", 70.0)


def test_delete_tombstone_blocks_resurrection(spark):
    s1 = apply_batch(None, ev(spark, [("A1", "c", 1, 10), ("A1", "d", 9, None)]))
    s2 = apply_batch(s1, ev(spark, [("A1", "u", 6, 60)]))  # older update after delete
    assert live_rows(s2).count() == 0
    s3 = apply_batch(s2, ev(spark, [("A1", "c", 12, 5)]))  # genuine re-open with newer seq
    assert state_dict(live_rows(s3)) == {"A1": (12, "c", 5.0)}
