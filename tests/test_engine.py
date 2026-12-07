"""Unit tests for snapshot-guard."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from snapshot_guard import (
    INPUT_SCHEMA,
    MAX_JSON_BYTES,
    OUTPUT_SCHEMA,
    SchemaError,
    SnapshotConfig,
    SnapshotStage,
    normalize_snapshot,
    parse_snapshot_json,
)


CONFIG = SnapshotConfig(
    stores={"NORTH": "LOC-NORTH", "EAST": "LOC-EAST", "WEST": "LOC-WEST"},
    timezone="UTC",
    currency="USD",
)


def make_fixture(kind: str = "daily") -> dict:
    by_kind = {
        "daily": ("2026-12-01", {"revenue": 0, "expenses": None, "cash_sales": 1500}),
        "inventory": (
            "2026-12-01",
            {
                "kind": "daily",
                "lines": [{"sku": "SYN-RICE", "unit": "kg", "actual": "1.250", "expected": None}],
            },
        ),
        "attendance": (
            "2026-12",
            {"recorded_minutes": 0, "approved_makeup_minutes": 30, "approved_leave_minutes": None},
        ),
        "transfer": (
            "2026-12-01",
            {
                "origin": "NORTH",
                "destination": "EAST",
                "state": "sent",
                "lines": [{"sku": "SYN-RICE", "unit": "kg", "quantity": "1.250"}],
            },
        ),
    }
    period, fields = by_kind[kind]
    return {
        "schema": INPUT_SCHEMA,
        "kind": kind,
        "store": "NORTH",
        "period": period,
        "reference": "SYN-BASIS-01",
        "revision": 1,
        "status": "available",
        "fields": fields,
    }


class TestSnapshotGuard(unittest.TestCase):
    def test_daily_separates_explicit_zero_from_unknown_null(self) -> None:
        row = normalize_snapshot(make_fixture("daily"), CONFIG)
        self.assertEqual(row["schema_version"], OUTPUT_SCHEMA)
        self.assertEqual(row["store_id"], "LOC-NORTH")
        self.assertEqual(row["business_date"], "2026-12-01")
        self.assertEqual(row["business_month"], "2026-12")
        self.assertEqual(row["fields"]["revenue"], 0)
        self.assertIsNone(row["fields"]["expenses"])
        self.assertIsNone(row["fields"]["cash_in"])
        self.assertEqual(row["promotion"], "not_authorized")

    def test_unavailable_statuses_never_project_as_zero(self) -> None:
        for status in ("missing", "conflict", "no_business_data", "future"):
            payload = make_fixture("daily")
            payload["status"] = status
            payload["fields"] = {}
            row = normalize_snapshot(payload, CONFIG)
            self.assertEqual(row["status"], status)
            self.assertEqual(row["fields"], {})

    def test_unavailable_status_rejects_non_empty_metrics(self) -> None:
        payload = make_fixture("daily")
        payload["status"] = "missing"
        with self.assertRaisesRegex(SchemaError, "^values_under_unavailable_status$"):
            normalize_snapshot(payload, CONFIG)

    def test_inventory_decimal_normalization_and_signed_difference(self) -> None:
        row = normalize_snapshot(make_fixture("inventory"), CONFIG)
        self.assertEqual(row["fields"]["lines"][0]["actual"], "1.25")
        self.assertIsNone(row["fields"]["lines"][0]["difference"])

        with_expected = make_fixture("inventory")
        with_expected["fields"]["lines"][0]["expected"] = "2.000"
        row2 = normalize_snapshot(with_expected, CONFIG)
        self.assertEqual(row2["fields"]["lines"][0]["difference"], "-0.75")

    def test_attendance_uses_month_only_and_excludes_payroll(self) -> None:
        row = normalize_snapshot(make_fixture("attendance"), CONFIG)
        self.assertIsNone(row["business_date"])
        self.assertEqual(row["business_month"], "2026-12")
        self.assertEqual(row["fields"]["recorded_minutes"], 0)
        self.assertIsNone(row["fields"]["approved_leave_minutes"])
        self.assertNotIn("payroll", row["fields"])

    def test_bilateral_transfer_deduplicates_origin_and_destination_views(self) -> None:
        from_origin = make_fixture("transfer")
        from_dest = deepcopy(from_origin)
        from_dest["store"] = "EAST"
        self.assertEqual(
            normalize_snapshot(from_origin, CONFIG),
            normalize_snapshot(from_dest, CONFIG),
        )
        stage = SnapshotStage(CONFIG)
        r1 = stage.ingest(from_origin)
        r2 = stage.ingest(from_dest)
        self.assertEqual(r1.outcome, "accepted")
        self.assertEqual(r2.outcome, "duplicate")
        self.assertEqual(r1.digest, r2.digest)
        self.assertEqual(stage.count, 1)

    def test_transfer_date_change_surfaces_as_conflict_not_new_document(self) -> None:
        stage = SnapshotStage(CONFIG)
        r1 = stage.ingest(make_fixture("transfer"))
        mutated = make_fixture("transfer")
        mutated["period"] = "2026-12-02"
        r2 = stage.ingest(mutated)
        self.assertEqual(r1.key, r2.key)
        self.assertEqual(r2.outcome, "conflict")
        inspected = stage.inspect(r1.key)
        self.assertEqual(inspected["status"], "conflict")
        self.assertEqual(len(inspected["versions"]), 2)

    def test_transfer_rejects_self_transfer_and_unrelated_store(self) -> None:
        self_xfer = make_fixture("transfer")
        self_xfer["fields"]["destination"] = "NORTH"
        with self.assertRaisesRegex(SchemaError, "^transfer_scope_mismatch$"):
            normalize_snapshot(self_xfer, CONFIG)

        third_party = make_fixture("transfer")
        third_party["store"] = "WEST"
        with self.assertRaisesRegex(SchemaError, "^transfer_scope_mismatch$"):
            normalize_snapshot(third_party, CONFIG)

    def test_duplicate_detection_ignores_key_and_line_order_and_decimal_zeros(self) -> None:
        stage = SnapshotStage(CONFIG)
        a = make_fixture("inventory")
        a["fields"]["lines"].append(
            {"sku": "SYN-SALT", "unit": "kg", "actual": "0.000", "expected": "2"}
        )
        b = deepcopy(a)
        b["fields"]["lines"].reverse()
        b["fields"]["lines"][0]["actual"] = "0"
        b = dict(reversed(list(b.items())))
        self.assertEqual(stage.ingest(a).outcome, "accepted")
        self.assertEqual(stage.ingest(b).outcome, "duplicate")

    def test_conflict_preserves_all_variants_and_replays_idempotently(self) -> None:
        stage = SnapshotStage(CONFIG)
        first = stage.ingest(make_fixture("daily"))
        second_payload = make_fixture("daily")
        second_payload["fields"]["revenue"] = 9900
        second = stage.ingest(second_payload)
        self.assertEqual(second.outcome, "conflict")
        summary = stage.inspect(first.key)
        self.assertEqual(summary["status"], "conflict")
        self.assertEqual(summary["primary_digest"], first.digest)
        self.assertEqual(len(summary["versions"]), 2)
        # Replaying the second variant returns duplicate without creating a third copy.
        self.assertEqual(stage.ingest(second_payload).outcome, "duplicate")
        self.assertEqual(stage.inspect(first.key), summary)

    def test_new_revision_never_overwrites_silently(self) -> None:
        stage = SnapshotStage(CONFIG)
        r1 = stage.ingest(make_fixture("daily"))
        rev2 = make_fixture("daily")
        rev2["revision"] = 2
        r2 = stage.ingest(rev2)
        self.assertEqual(r2.outcome, "conflict")
        self.assertEqual(stage.inspect(r1.key)["primary_digest"], r1.digest)

    def test_invalid_payload_does_not_mutate_stage_or_echo_values(self) -> None:
        stage = SnapshotStage(CONFIG)
        bad = make_fixture("daily")
        bad["store"] = "SECRET-STORE-TOKEN-999"
        with self.assertRaises(SchemaError) as ctx:
            stage.ingest(bad)
        self.assertEqual(str(ctx.exception), "unknown_store")
        self.assertNotIn("SECRET-STORE-TOKEN-999", str(ctx.exception))
        self.assertEqual(stage.count, 0)

    def test_json_parser_rejects_duplicate_keys_nan_and_oversized(self) -> None:
        raw = b'{"schema":"ops-snapshot.v1","schema":"ops-snapshot.v1"}'
        with self.assertRaisesRegex(SchemaError, "^duplicate_json_key$"):
            parse_snapshot_json(raw, CONFIG)

        nan_payload = (
            '{"schema":"ops-snapshot.v1","kind":"daily","store":"NORTH",'
            '"period":"2026-12-01","reference":"SYN-NAN","revision":1,'
            '"status":"available","fields":{"revenue":NaN}}'
        ).encode("utf-8")
        with self.assertRaisesRegex(SchemaError, "^non_finite_number$"):
            parse_snapshot_json(nan_payload, CONFIG)

        with self.assertRaisesRegex(SchemaError, "^invalid_json_size$"):
            parse_snapshot_json(b" " * (MAX_JSON_BYTES + 1), CONFIG)

        valid_bytes = json.dumps(make_fixture("daily")).encode("utf-8")
        stage = SnapshotStage(CONFIG)
        self.assertEqual(stage.ingest_json(valid_bytes).outcome, "accepted")

    def test_invalid_calendar_date_and_zero_transfer_rejected(self) -> None:
        bad_date = make_fixture("daily")
        bad_date["period"] = "2026-02-30"
        with self.assertRaisesRegex(SchemaError, "^invalid_date$"):
            normalize_snapshot(bad_date, CONFIG)

        zero_xfer = make_fixture("transfer")
        zero_xfer["fields"]["lines"][0]["quantity"] = "0.000"
        with self.assertRaisesRegex(SchemaError, "^zero_transfer_quantity$"):
            normalize_snapshot(zero_xfer, CONFIG)

    def test_capacity_bounds_enforced(self) -> None:
        stage = SnapshotStage(CONFIG, max_keys=1, max_variants=2)
        r1 = stage.ingest(make_fixture("daily"))
        self.assertEqual(r1.outcome, "accepted")

        # Second distinct key hits max_keys
        other = make_fixture("daily")
        other["store"] = "EAST"
        self.assertEqual(stage.ingest(other).outcome, "capacity")

        # Same key allows 2nd variant, rejects 3rd variant
        v2 = make_fixture("daily")
        v2["fields"]["revenue"] = 10
        v3 = make_fixture("daily")
        v3["fields"]["revenue"] = 20
        self.assertEqual(stage.ingest(v2).outcome, "conflict")
        self.assertEqual(stage.ingest(v3).outcome, "capacity")

    def test_concurrent_ingestion_thread_safety(self) -> None:
        stage = SnapshotStage(CONFIG)
        payload = make_fixture("daily")

        def worker(idx: int) -> str:
            item = deepcopy(payload)
            if idx % 2 == 1:
                item["fields"]["revenue"] = 500
            return stage.ingest(item).outcome

        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(worker, range(40)))

        self.assertEqual(outcomes.count("accepted"), 1)
        self.assertEqual(outcomes.count("conflict"), 1)
        self.assertEqual(outcomes.count("duplicate"), 38)
        inspected = stage.inspect(stage.keys()[0])
        self.assertEqual(inspected["status"], "conflict")
        self.assertEqual(len(inspected["versions"]), 2)

    def test_summarize_for_agent_separates_buckets(self) -> None:
        stage = SnapshotStage(CONFIG)
        stage.ingest(make_fixture("daily"))
        missing_east = make_fixture("daily")
        missing_east["store"] = "EAST"
        missing_east["status"] = "missing"
        missing_east["fields"] = {}
        stage.ingest(missing_east)

        conflict_west = make_fixture("daily")
        conflict_west["store"] = "WEST"
        stage.ingest(conflict_west)
        conflict_west_v2 = deepcopy(conflict_west)
        conflict_west_v2["fields"]["revenue"] = 888
        stage.ingest(conflict_west_v2)

        summary = stage.summarize_for_agent(kind="daily")
        self.assertEqual(summary["promotion"], "not_authorized")
        self.assertEqual(summary["counts"]["available"], 1)
        self.assertEqual(summary["counts"]["missing"], 1)
        self.assertEqual(summary["counts"]["conflict"], 1)
        self.assertEqual(summary["counts"]["future"], 0)
        self.assertEqual(summary["counts"]["no_business_data"], 0)


if __name__ == "__main__":
    unittest.main()
