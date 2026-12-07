"""Runnable synthetic two-store demo for snapshot-guard."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from snapshot_guard import INPUT_SCHEMA, SnapshotConfig, SnapshotStage


def main() -> None:
    config = SnapshotConfig(
        stores={"NORTH": "LOC-NORTH", "EAST": "LOC-EAST"},
        timezone="UTC",
        currency="USD",
    )
    stage = SnapshotStage(config)

    # 1. North Store reports an available daily snapshot with explicit zero expenses and unknown cash_in.
    north_daily = {
        "schema": INPUT_SCHEMA,
        "kind": "daily",
        "store": "NORTH",
        "period": "2026-12-06",
        "reference": "SYN-NORTH-DAY-01",
        "revision": 1,
        "status": "available",
        "fields": {"revenue": 128_500, "expenses": 0, "cash_sales": 24_000},
    }
    r1 = stage.ingest(north_daily)
    # Identical replay with different key order -> duplicate (no double counting)
    r1_replay = stage.ingest(dict(reversed(list(north_daily.items()))))

    # 2. East Store did NOT report yet -> explicitly staged as "missing" (never projected as 0).
    east_missing = {
        "schema": INPUT_SCHEMA,
        "kind": "daily",
        "store": "EAST",
        "period": "2026-12-06",
        "reference": "SYN-EAST-DAY-01",
        "revision": 1,
        "status": "missing",
        "fields": {},
    }
    r2 = stage.ingest(east_missing)

    # 3. A conflicting revision arrives for North Store -> both variants preserved for human review.
    north_conflict = {
        **north_daily,
        "reference": "SYN-NORTH-DAY-01-REV2",
        "revision": 2,
        "fields": {"revenue": 131_200, "expenses": 0, "cash_sales": 24_000},
    }
    r3 = stage.ingest(north_conflict)

    # 4. Bilateral transfer read from origin (NORTH) and destination (EAST) -> deduplicated to 1 record.
    transfer_from_origin = {
        "schema": INPUT_SCHEMA,
        "kind": "transfer",
        "store": "NORTH",
        "period": "2026-12-06",
        "reference": "SYN-XFER-009",
        "revision": 1,
        "status": "available",
        "fields": {
            "origin": "NORTH",
            "destination": "EAST",
            "state": "sent",
            "lines": [{"sku": "SYN-BROTH-BASE", "unit": "kg", "quantity": "12.500"}],
        },
    }
    transfer_from_dest = {**transfer_from_origin, "store": "EAST"}
    r4_origin = stage.ingest(transfer_from_origin)
    r4_dest = stage.ingest(transfer_from_dest)

    print("Receipts:")
    print(f"  North daily #1:       {r1.outcome} ({r1.digest[:12]})")
    print(f"  North daily replay:   {r1_replay.outcome} ({r1_replay.digest[:12]})")
    print(f"  East daily missing:   {r2.outcome} ({r2.digest[:12]})")
    print(f"  North daily rev2:     {r3.outcome} ({r3.digest[:12]})")
    print(f"  Transfer (origin):    {r4_origin.outcome} ({r4_origin.digest[:12]})")
    print(f"  Transfer (dest read): {r4_dest.outcome} ({r4_dest.digest[:12]})")
    print("\nAgent-safe summary:")
    print(json.dumps(stage.summarize_for_agent(), indent=2))


if __name__ == "__main__":
    main()
