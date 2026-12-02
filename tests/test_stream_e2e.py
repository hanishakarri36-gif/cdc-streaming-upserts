import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import generate_events as gen  # noqa: E402

from cdc.merge import live_rows  # noqa: E402
from cdc.stream import StateStore, build_query, read_events  # noqa: E402


def test_out_of_order_stream_converges_to_expected_state(spark, tmp_path):
    rng = random.Random(3)
    events = gen.build_events(accounts=40, updates=6, rng=rng)
    gen.write_batches(events, tmp_path / "events", batches=4, rng=rng, dup_ratio=0.1)
    expected = gen.expected_state(events)

    q = build_query(spark, read_events(spark, "file", str(tmp_path / "events")),
                    str(tmp_path / "state"), str(tmp_path / "chk"), available_now=True)
    q.awaitTermination()

    state = StateStore(str(tmp_path / "state")).read(spark)
    got = {r.account_id: r.seq for r in live_rows(state).collect()}
    assert got == {k: v["seq"] for k, v in expected.items()}
    assert q.lastProgress is not None
