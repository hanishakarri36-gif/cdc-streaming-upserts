"""Generate synthetic, deliberately out-of-order CDC events for fake accounts.

Writes N JSON-lines files to simulate N delivery batches, and prints the
expected final state so results can be checked by hand.
"""
from __future__ import annotations

import argparse
import json
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path


def build_events(accounts: int, updates: int, rng: random.Random) -> list[dict]:
    events, t0 = [], datetime(2026, 6, 1, 9, 0, 0)
    for a in range(1, accounts + 1):
        key, seq, bal = f"A{a:05d}", 0, round(rng.uniform(100, 5000), 2)
        for i in range(updates):
            seq += rng.randint(1, 5)
            op = "c" if i == 0 else ("d" if i == updates - 1 and rng.random() < 0.15 else "u")
            bal = round(bal + rng.uniform(-200, 200), 2)
            events.append({
                "event_id": uuid.UUID(int=rng.getrandbits(128)).hex,
                "account_id": key, "op": op, "seq": seq,
                "event_time": (t0 + timedelta(seconds=seq)).isoformat(),
                "balance": None if op == "d" else bal,
                "status": "CLOSED" if op == "d" else "OPEN",
                "updated_by": "synthetic",
            })
    return events


def expected_state(events: list[dict]) -> dict[str, dict]:
    latest: dict[str, dict] = {}
    for e in events:
        if e["account_id"] not in latest or e["seq"] > latest[e["account_id"]]["seq"]:
            latest[e["account_id"]] = e
    return {k: v for k, v in latest.items() if v["op"] != "d"}


def write_batches(events: list[dict], out: Path, batches: int, rng: random.Random, dup_ratio: float) -> None:
    shuffled = events[:] + [dict(e) for e in events if rng.random() < dup_ratio]  # replays
    rng.shuffle(shuffled)  # out-of-order delivery across and within files
    out.mkdir(parents=True, exist_ok=True)
    size = -(-len(shuffled) // batches)
    for b in range(batches):
        with open(out / f"batch_{b:03d}.json", "w") as fh:
            fh.writelines(json.dumps(e) + "\n" for e in shuffled[b * size:(b + 1) * size])


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="data/events")
    p.add_argument("--accounts", type=int, default=200)
    p.add_argument("--updates", type=int, default=6)
    p.add_argument("--batches", type=int, default=4)
    p.add_argument("--seed", type=int, default=11)
    a = p.parse_args()
    rng = random.Random(a.seed)
    ev = build_events(a.accounts, a.updates, rng)
    write_batches(ev, Path(a.out), a.batches, rng, dup_ratio=0.05)
    print(f"{len(ev)} events in {a.batches} files; expected live accounts: {len(expected_state(ev))}")


if __name__ == "__main__":
    main()
