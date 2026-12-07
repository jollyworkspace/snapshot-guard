"""Deterministic multi-location operational snapshot normalization and conflict-preserving staging.

Designed as a fail-closed boundary between raw operational exports and AI agents or
management dashboards:

- Never projects ``missing``, ``conflict``, ``no_business_data``, or ``future`` records as ``0``.
- Deduplicates identical canonical payloads regardless of dict key order, line order, or trailing decimal zeros.
- Canonicalizes bilateral store-to-store transfers under one origin-owned identity so origin and
  destination reads never double-count the same movement.
- Preserves every conflicting variant with its SHA-256 digest and source metadata instead of
  silently overwriting or picking a winner on behalf of a human reviewer.
- Rejects malformed JSON, duplicate object keys, non-finite numbers, and oversized payloads
  without echoing untrusted values in exception messages.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
import re
from threading import RLock
from typing import Any, Mapping


INPUT_SCHEMA = "ops-snapshot.v1"
OUTPUT_SCHEMA = "canonical-ops-snapshot.v1"
KINDS = frozenset(("daily", "inventory", "attendance", "transfer"))
STATUSES = frozenset(("available", "missing", "conflict", "no_business_data", "future"))

REF_PATTERN = re.compile(r"[A-Z][A-Z0-9_-]{1,31}")
SKU_PATTERN = re.compile(r"[A-Z][A-Z0-9_-]{1,31}")
QTY_PATTERN = re.compile(r"(?:0|[1-9][0-9]{0,8})(?:\.[0-9]{1,3})?")
PERIOD_DAY = re.compile(r"20[0-9]{2}-[0-9]{2}-[0-9]{2}")
PERIOD_MONTH = re.compile(r"20[0-9]{2}-(?:0[1-9]|1[0-2])")
CURRENCY_PATTERN = re.compile(r"[A-Z]{3}")

DEFAULT_UNITS = frozenset(
    ("kg", "g", "L", "ml", "case", "box", "pack", "bag", "bottle", "unit", "portion")
)
FINANCE_FIELDS = (
    "revenue",
    "expenses",
    "cash_sales",
    "cash_in",
    "cash_out",
    "opening_cash",
    "closing_cash",
)
WORK_FIELDS = (
    "recorded_minutes",
    "approved_makeup_minutes",
    "approved_leave_minutes",
)
MAX_JSON_BYTES = 65_536


class SchemaError(ValueError):
    """Stable machine-readable validation reason without echoing caller-supplied values."""


@dataclass(frozen=True, slots=True)
class SnapshotConfig:
    """Registry and domain settings for snapshot canonicalization."""

    stores: Mapping[str, str]
    timezone: str = "UTC"
    currency: str = "USD"
    units: frozenset[str] = field(default_factory=lambda: DEFAULT_UNITS)

    def __post_init__(self) -> None:
        if not isinstance(self.stores, Mapping) or not self.stores:
            raise SchemaError("invalid_store_registry")
        for alias, canonical in self.stores.items():
            if type(alias) is not str or not alias or type(canonical) is not str or not canonical:
                raise SchemaError("invalid_store_registry")
        if type(self.timezone) is not str or not self.timezone:
            raise SchemaError("invalid_timezone")
        if type(self.currency) is not str or not CURRENCY_PATTERN.fullmatch(self.currency):
            raise SchemaError("invalid_currency")
        if not isinstance(self.units, (set, frozenset)) or not self.units:
            raise SchemaError("invalid_unit_registry")
        if any(type(u) is not str or not u for u in self.units):
            raise SchemaError("invalid_unit_registry")


def _fail(reason: str) -> None:
    raise SchemaError(reason)


def _check(value: Any, regex: re.Pattern[str], reason: str) -> str:
    if type(value) is not str or not regex.fullmatch(value):
        _fail(reason)
    return value


def _object(data: Any, keys: set[str], reason: str, *, optional: bool = False) -> dict[str, Any]:
    if type(data) is not dict or any(type(k) is not str for k in data):
        _fail(reason)
    present = set(data)
    if present - keys or (not optional and present != keys):
        _fail(reason)
    return data


def _enum(value: Any, options: Any, reason: str) -> str:
    if type(value) is not str or value not in options:
        _fail(reason)
    return value


def _int(value: Any, low: int, high: int, reason: str, *, nullable: bool = False) -> int | None:
    if value is None and nullable:
        return None
    if type(value) is not int or not low <= value <= high:
        _fail(reason)
    return value


def _period(raw: Any, kind: str) -> str:
    if kind == "attendance":
        return _check(raw, PERIOD_MONTH, "invalid_month")
    _check(raw, PERIOD_DAY, "invalid_date")
    try:
        date.fromisoformat(raw)
    except ValueError:
        _fail("invalid_date")
    return raw


def _decimal(value: Any) -> Decimal:
    return Decimal(_check(value, QTY_PATTERN, "invalid_quantity"))


def _format_quantity(value: Decimal) -> str:
    return "0" if not value else format(value.normalize(), "f")


def _normalize_lines(raw: Any, *, inventory: bool, units: frozenset[str]) -> list[dict[str, Any]]:
    if type(raw) is not list or not 1 <= len(raw) <= 64:
        _fail("invalid_line_count")
    fields = {"sku", "unit", "actual", "expected"} if inventory else {"sku", "unit", "quantity"}
    output: list[dict[str, Any]] = []
    used: set[Any] = set()
    for data in raw:
        _object(data, fields, "invalid_line")
        sku = _check(data["sku"], SKU_PATTERN, "invalid_sku")
        unit = _enum(data["unit"], units, "invalid_unit")
        key = sku if inventory else (sku, unit)
        if key in used:
            _fail("duplicate_line")
        used.add(key)
        item: dict[str, Any] = {"sku": sku, "unit": unit}
        if inventory:
            actual = _decimal(data["actual"])
            raw_expected = data["expected"]
            expected = None if raw_expected is None else _decimal(raw_expected)
            item.update(
                actual=_format_quantity(actual),
                expected=None if expected is None else _format_quantity(expected),
                difference=None if expected is None else _format_quantity(actual - expected),
            )
        else:
            quantity = _decimal(data["quantity"])
            if not quantity:
                _fail("zero_transfer_quantity")
            item["quantity"] = _format_quantity(quantity)
        output.append(item)
    return sorted(output, key=lambda x: (x["sku"], x["unit"]))


def _normalize_body(
    kind: str,
    status: str,
    source: Any,
    store: str,
    config: SnapshotConfig,
) -> dict[str, Any]:
    if status != "available":
        _object(source, set(), "values_under_unavailable_status")
        # Invariant: absent, conflicted, or future records are never projected as zero.
        return {}

    if kind in ("daily", "attendance"):
        fields = FINANCE_FIELDS if kind == "daily" else WORK_FIELDS
        cap = 10**13 - 1 if kind == "daily" else 1000 * 31 * 24 * 60
        _object(source, set(fields), "invalid_metric_fields", optional=True)
        return {k: _int(source.get(k), 0, cap, "invalid_metric", nullable=True) for k in fields}

    if kind == "inventory":
        _object(source, {"kind", "lines"}, "invalid_count_fields")
        return {
            "kind": _enum(source["kind"], {"opening", "daily", "physical"}, "invalid_count_kind"),
            "lines": _normalize_lines(source["lines"], inventory=True, units=config.units),
        }

    _object(source, {"origin", "destination", "state", "lines"}, "invalid_transfer_fields")
    origin = _enum(source["origin"], config.stores, "invalid_origin")
    destination = _enum(source["destination"], config.stores, "invalid_destination")
    if origin == destination or store not in (origin, destination):
        _fail("transfer_scope_mismatch")
    return {
        "origin": config.stores[origin],
        "destination": config.stores[destination],
        "state": _enum(source["state"], {"sent", "received"}, "invalid_transfer_state"),
        "lines": _normalize_lines(source["lines"], inventory=False, units=config.units),
        "quantity_unit": "declared_per_line",
    }


def normalize_snapshot(payload: Any, config: SnapshotConfig) -> dict[str, Any]:
    """Return a canonical snapshot dict without retaining references to caller objects."""
    if not isinstance(config, SnapshotConfig):
        _fail("invalid_config")
    _object(
        payload,
        {"schema", "kind", "store", "period", "reference", "revision", "status", "fields"},
        "invalid_envelope",
    )
    _enum(payload["schema"], {INPUT_SCHEMA}, "unsupported_schema")
    kind = _enum(payload["kind"], KINDS, "unsupported_kind")
    store = _enum(payload["store"], config.stores, "unknown_store")
    period = _period(payload["period"], kind)
    ref = _check(payload["reference"], REF_PATTERN, "invalid_reference")
    revision = _int(payload["revision"], 1, 2**31 - 1, "invalid_revision")
    status = _enum(payload["status"], STATUSES, "invalid_status")
    if kind == "transfer" and status != "available":
        _fail("transfer_identity_unavailable")

    body = _normalize_body(kind, status, payload["fields"], store, config)
    # Bilateral transfers share one origin-owned identity so both endpoints canonicalize identically.
    canonical_store = body["origin"] if kind == "transfer" else config.stores[store]
    return {
        "schema_version": OUTPUT_SCHEMA,
        "source_schema": INPUT_SCHEMA,
        "kind": kind,
        "store_id": canonical_store,
        "business_date": None if kind == "attendance" else period,
        "business_month": period if kind == "attendance" else period[:7],
        "business_timezone": config.timezone,
        "currency": config.currency,
        "source_reference": ref,
        "source_revision": revision,
        "status": status,
        "promotion": "not_authorized",
        "fields": body,
    }


def parse_snapshot_json(data: bytes, config: SnapshotConfig) -> dict[str, Any]:
    """Parse byte-bounded UTF-8 JSON while rejecting duplicate keys and non-finite constants."""
    if type(data) is not bytes or not data or len(data) > MAX_JSON_BYTES:
        _fail("invalid_json_size")

    def reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        output: dict[str, Any] = {}
        for k, v in pairs:
            if k in output:
                _fail("duplicate_json_key")
            output[k] = v
        return output

    try:
        parsed = json.loads(
            data.decode("utf-8"),
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=lambda _: _fail("non_finite_number"),
        )
        normalize_snapshot(parsed, config)
        return parsed
    except SchemaError:
        raise
    except (ValueError, RecursionError):
        _fail("invalid_json")


def _canonical_bytes(row: dict[str, Any]) -> bytes:
    return json.dumps(
        row,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _logical_key(row: dict[str, Any]) -> tuple[str, str, str, str]:
    kind = row["kind"]
    suffix = row["source_reference"] if kind in ("inventory", "transfer") else ""
    # Transfers omit date from their identity so a mutated date surfaces as a conflict.
    period = "" if kind == "transfer" else (row["business_date"] or row["business_month"])
    return (kind, row["store_id"], period, suffix)


@dataclass(frozen=True, slots=True)
class Receipt:
    """Immutable ingestion receipt for a single staged snapshot."""

    outcome: str
    key: tuple[str, str, str, str]
    digest: str


class SnapshotStage:
    """Bounded, thread-safe, conflict-preserving staging engine.

    Never overwrites existing snapshots and never promotes data automatically.
    """

    def __init__(
        self,
        config: SnapshotConfig,
        *,
        max_keys: int = 1024,
        max_variants: int = 128,
        max_bytes: int = 16 * 1024 * 1024,
    ) -> None:
        if not isinstance(config, SnapshotConfig):
            _fail("invalid_config")
        self._config = config
        self._max_keys = _int(max_keys, 1, 4096, "invalid_key_capacity")
        self._max_variants = _int(max_variants, 1, 256, "invalid_variant_capacity")
        self._max_bytes = _int(max_bytes, 1, 64 * 1024 * 1024, "invalid_byte_capacity")
        self._items: dict[tuple[str, str, str, str], dict[str, bytes]] = {}
        self._used_bytes = 0
        self._guard = RLock()

    @property
    def count(self) -> int:
        with self._guard:
            return len(self._items)

    def keys(self) -> list[tuple[str, str, str, str]]:
        with self._guard:
            return sorted(self._items.keys())

    def ingest(self, payload: dict[str, Any]) -> Receipt:
        return self._stage(normalize_snapshot(payload, self._config))

    def ingest_json(self, raw_json: bytes) -> Receipt:
        return self.ingest(parse_snapshot_json(raw_json, self._config))

    def _stage(self, row: dict[str, Any]) -> Receipt:
        raw = _canonical_bytes(row)
        digest = sha256(raw).hexdigest()
        key = _logical_key(row)
        with self._guard:
            variants = self._items.get(key)
            if variants is not None and digest in variants:
                return Receipt("duplicate", key, digest)
            if (
                (variants is None and len(self._items) >= self._max_keys)
                or (variants is not None and len(variants) >= self._max_variants)
                or self._used_bytes + len(raw) > self._max_bytes
            ):
                return Receipt("capacity", key, digest)
            outcome = "conflict" if variants else "accepted"
            self._items.setdefault(key, {})[digest] = raw
            self._used_bytes += len(raw)
            return Receipt(outcome, key, digest)

    def inspect(self, key: tuple[str, str, str, str]) -> dict[str, Any] | None:
        """Return all canonical variants for a logical key without selecting a winner."""
        with self._guard:
            variants = self._items.get(key)
            if variants is None:
                return None
            snapshots = [json.loads(variants[d]) | {"digest": d} for d in sorted(variants)]
            return {
                "status": "conflict" if len(variants) > 1 else snapshots[0]["status"],
                "primary_digest": next(iter(variants)),
                "versions": snapshots,
            }

    def summarize_for_agent(self, *, kind: str | None = None) -> dict[str, Any]:
        """Build a deterministic, provenance-tagged summary safe for LLM/agent consumption.

        Separates ``available`` records from ``missing``, ``conflict``, ``no_business_data``,
        and ``future`` records so downstream agents never conflate unreported periods with zero.
        """
        if kind is not None:
            _enum(kind, KINDS, "unsupported_kind")
        buckets: dict[str, list[dict[str, Any]]] = {status: [] for status in sorted(STATUSES)}
        with self._guard:
            target_keys = sorted(self._items.keys())
            for k in target_keys:
                if kind is not None and k[0] != kind:
                    continue
                entry = self.inspect(k)
                assert entry is not None
                buckets[entry["status"]].append(
                    {
                        "key": list(k),
                        "status": entry["status"],
                        "variant_count": len(entry["versions"]),
                        "versions": entry["versions"],
                    }
                )
        return {
            "schema": OUTPUT_SCHEMA,
            "promotion": "not_authorized",
            "counts": {status: len(items) for status, items in buckets.items()},
            "buckets": buckets,
        }
