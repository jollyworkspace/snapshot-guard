# snapshot-guard

A zero-dependency Python engine for **multi-location operational snapshot canonicalization, strict missing-vs-zero semantics, and conflict-preserving staging** — built as a fail-closed boundary between raw store/field data and AI agents or management dashboards.

## Built & Verified with Grok Bot

`snapshot-guard` is an open-source component extracted from **JollyMind AI**, our multi-store F&B operations suite. On this repository itself, **Grok Bot** independently audited all files for clean-room release and re-verified the 17/17 unit test suite and synthetic demo. In the broader parent platform where these invariants originated, Grok Bot serves as our independent release-gate reviewer — including a 40-concurrency stress run that surfaced 167 writer-starvation failures across 15,651 requests (re-verified clean across 17,391 requests after the fix) and synthetic disaster-recovery checks. The strict missing-vs-zero and conflict-preservation rules here reflect the data-integrity standards enforced across those reviews.

## Why This Exists

When AI agents or BI dashboards summarize multi-location operational data (daily sales, inventory counts, shift attendance, or inter-store transfers), three silent failure modes break trust immediately:

1. **Missing data turns into `0`**: An unreported store is treated as `$0` revenue, distorting totals and triggering false alarms.
2. **Last-write-wins hides discrepancies**: A revised or conflicting report silently overwrites an earlier submission instead of surfacing both sources for human review.
3. **Bilateral transfers double-count**: Reading the same transfer from both the origin and destination store creates two separate records.

`snapshot-guard` solves these at the deterministic layer *before* any LLM sees the data.

## Core Invariants

| Invariant | Behavior |
| :--- | :--- |
| **Strict 5-state availability** | Separates `available`, `missing`, `conflict`, `no_business_data`, and `future`. Non-empty metrics under unavailable states are rejected (`values_under_unavailable_status`). |
| **Zero vs. unknown (`None`)** | Explicit `0` stays `0`; omitted or unknown fields remain `None` (never defaulted to `0`). |
| **Conflict preservation** | Colliding revisions or values on the same logical key are staged as `outcome="conflict"` with **every canonical variant** and its SHA-256 digest preserved — never silently overwritten. |
| **Idempotent canonicalization** | Replays with reordered JSON keys, reordered inventory lines, or equivalent decimals (`"1.250"` vs `"1.25"`) produce the exact same SHA-256 digest (`outcome="duplicate"`). |
| **Origin-owned transfer identity** | A store-to-store transfer ingested from either origin or destination canonicalizes to one identical record; a mutated date surfaces as a conflict rather than a duplicate transfer. |
| **Fail-closed parsing & bounds** | Rejects duplicate JSON keys, `NaN`/`Infinity`, oversized JSON (`>64 KiB`), invalid calendar dates, and capacity overflows (`max_keys`, `max_variants`, `max_bytes`) without echoing untrusted values in `SchemaError`. |
| **Human-in-the-loop boundary** | Every canonical snapshot carries `"promotion": "not_authorized"` so staged records require explicit downstream approval before entering production ledgers. |

## Architecture

```
Raw Multi-Location Exports (daily / inventory / attendance / transfer)
        │
        ▼
parse_snapshot_json()   ──► Rejects duplicate keys, NaN/Infinity, >64 KiB
        │
        ▼
normalize_snapshot()    ──► Enforces 5-state availability, exact Decimal math,
        │                   origin-owned transfer identity, canonical JSON
        ▼
SnapshotStage.ingest()  ──► Thread-safe SHA-256 content-addressed staging:
        │                   accepted | duplicate | conflict | capacity
        ▼
summarize_for_agent()   ──► Provenance-tagged buckets for AI agents (e.g., Grok API
                            morning briefs & anomaly review) with zero silent coercion
```

## Quickstart

Requires **Python 3.10+** with **zero third-party dependencies**.

```python
from snapshot_guard import INPUT_SCHEMA, SnapshotConfig, SnapshotStage

config = SnapshotConfig(
    stores={"NORTH": "LOC-NORTH", "EAST": "LOC-EAST"},
    timezone="UTC",
    currency="USD",
)
stage = SnapshotStage(config)

# Store NORTH reports real data (revenue=128500 cents, expenses=0, cash_in=unknown)
r1 = stage.ingest({
    "schema": INPUT_SCHEMA,
    "kind": "daily",
    "store": "NORTH",
    "period": "2026-12-06",
    "reference": "SYN-NORTH-01",
    "revision": 1,
    "status": "available",
    "fields": {"revenue": 128500, "expenses": 0},
})

# Store EAST has not reported yet — explicitly staged as "missing", never coerced to 0
r2 = stage.ingest({
    "schema": INPUT_SCHEMA,
    "kind": "daily",
    "store": "EAST",
    "period": "2026-12-06",
    "reference": "SYN-EAST-01",
    "revision": 1,
    "status": "missing",
    "fields": {},
})

# A conflicting revision for NORTH preserves both variants for human review
r3 = stage.ingest({
    "schema": INPUT_SCHEMA,
    "kind": "daily",
    "store": "NORTH",
    "period": "2026-12-06",
    "reference": "SYN-NORTH-01-R2",
    "revision": 2,
    "status": "available",
    "fields": {"revenue": 131200, "expenses": 0},
})

print(r1.outcome, r2.outcome, r3.outcome)  # accepted accepted conflict
summary = stage.summarize_for_agent(kind="daily")
print(summary["counts"])  # {'available': 0, 'conflict': 1, 'future': 0, 'missing': 1, 'no_business_data': 0}
```

## Run the Demo & Tests

```bash
# Run the synthetic two-store demo
python3 examples/two_store_demo.py

# Run the full unit test suite (stdlib unittest only)
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests -v
```

## Scope & Safety

This repository contains **only** generic rule-engine code and synthetic test fixtures. It contains no production ledgers, credentials, or real business records, and is designed to sit upstream of LLM workflows (such as executive morning-brief generation and operational anomaly triage) so models reason over explicit provenance rather than guessed zeros.

## License

MIT — see [LICENSE](LICENSE).
