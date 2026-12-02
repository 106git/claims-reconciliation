"""Transactional ingestion and deterministic SQL-backed modelling."""

import csv
import hashlib
import json
import logging
import sqlite3
import time
from datetime import date
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from modernisation.coordination import database_writer, path_writer

LOG = logging.getLogger(__name__)
SQL = Path(__file__).parent / "sql"
FIELDS = {
    "customers": {"customer_id", "revision", "effective_at", "name", "state"},
    "policies": {"policy_id", "customer_id", "revision", "effective_at", "product", "premium_cents"},
    "claims": {"claim_id", "policy_id", "revision", "effective_at", "status", "incurred_cents"},
    "payments": {"payment_id", "claim_id", "revision", "effective_at", "kind", "amount_cents",
                 "reference", "reverses_payment_id"},
}
IDS = {"customers": "customer_id", "policies": "policy_id", "claims": "claim_id", "payments": "payment_id"}


def record_event(db: sqlite3.Connection, run_id: int | None, stage: str,
                 status: str, details: dict[str, Any]) -> None:
    db.execute("INSERT INTO pipeline_events(run_id,stage,status,details) VALUES (?,?,?,?)",
               (run_id, stage, status, json.dumps(details)))


@path_writer
def connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    db.executescript((SQL / "schema.sql").read_text(encoding="utf-8"))
    return db


def land(db: sqlite3.Connection, source: str, records: list[dict[str, Any]]) -> None:
    for record in records:
        payload = json.dumps(record, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(payload.encode()).hexdigest()
        db.execute("INSERT OR IGNORE INTO bronze(source,digest,payload) VALUES (?,?,?)",
                   (source, digest, payload))


def fetch_page(url: str, attempts: int = 3,
               on_retry: Callable[[int, str], None] | None = None) -> dict[str, Any]:
    for attempt in range(attempts):
        try:
            with urlopen(url, timeout=5) as response:
                body: Any = json.load(response)
            if not isinstance(body, dict) or body.get("schema_version") != 1:
                raise ValueError("Unsupported API envelope schema")
            if (not isinstance(body.get("records"), list)
                    or not all(isinstance(row, dict) for row in body["records"])
                    or type(body.get("next_offset")) is not int
                    or type(body.get("has_more")) is not bool):
                raise ValueError("Malformed API page")
            return body
        except (HTTPError, URLError, TimeoutError) as error:
            if isinstance(error, HTTPError) and error.code not in {429, 500, 502, 503, 504}:
                raise
            if attempt == attempts - 1:
                raise
            LOG.warning("source_retry attempt=%s reason=%s", attempt + 1, error)
            if on_retry:
                on_retry(attempt + 1, str(error))
            time.sleep(0.05 * 2 ** attempt)
    raise RuntimeError("Retry loop exhausted")


def ingest(db: sqlite3.Connection, root: Path, api_url: str, fail_after_pages: int | None,
           run_id: int | None = None) -> None:
    customers = json.loads((root / "customers.json").read_text(encoding="utf-8"))
    if not isinstance(customers, list) or not all(isinstance(row, dict) for row in customers):
        raise ValueError("Customer source must be an array of objects")
    with (root / "policies.csv").open(newline="", encoding="utf-8") as handle:
        policies = list(csv.DictReader(handle))
    with db:
        land(db, "customers", customers)
        land(db, "policies", policies)
        payment_file = root / "payments.json"
        if payment_file.exists():
            payments = json.loads(payment_file.read_text(encoding="utf-8"))
            if not isinstance(payments, list) or not all(isinstance(row, dict) for row in payments):
                raise ValueError("Payment source must be an array of objects")
            land(db, "payments", payments)
        record_event(db, run_id, "sources", "committed", {"message": "File snapshots landed in Bronze"})
    checkpoint = db.execute("SELECT offset FROM checkpoints WHERE source='claims'").fetchone()
    offset = checkpoint[0] if checkpoint else 0
    pages = 0
    def retry_event(attempt: int, reason: str) -> None:
        with db:
            record_event(db, run_id, "ingestion", "retry", {"attempt": attempt, "reason": reason,
                                                           "checkpoint": offset})

    with db:
        record_event(db, run_id, "ingestion", "started", {"checkpoint": offset})
    while True:
        page = fetch_page(f"{api_url}/claims?offset={offset}", on_retry=retry_event)
        next_offset = page["next_offset"]
        if next_offset < offset or next_offset != offset + len(page["records"]):
            raise ValueError("API cursor does not match record count; checkpoint unchanged")
        if page["has_more"] and next_offset == offset:
            raise ValueError("Non-advancing API cursor")
        with db:
            land(db, "claims", page["records"])
            db.execute("INSERT INTO checkpoints VALUES ('claims',?) "
                       "ON CONFLICT(source) DO UPDATE SET offset=excluded.offset", (next_offset,))
            record_event(db, run_id, "bronze", "committed",
                         {"checkpoint": next_offset, "records": len(page["records"])})
        pages += 1
        LOG.info("page_committed offset=%s records=%s", next_offset, len(page["records"]))
        if fail_after_pages is not None and pages >= fail_after_pages:
            raise RuntimeError("Injected failure after durable page commit")
        offset = next_offset
        if not page["has_more"]:
            return


def integer(value: Any) -> int:
    # CSV integer strings are allowed; JSON floats and booleans are not silently coerced.
    if type(value) is int:
        return int(value)
    if isinstance(value, str) and value.isdecimal():
        return int(value)
    raise ValueError("expected integer")


def validate(source: str, record: dict[str, Any]) -> dict[str, Any]:
    if set(record) != FIELDS[source]:
        raise ValueError(f"schema mismatch: expected {sorted(FIELDS[source])}, got {sorted(record)}")
    result = record.copy()
    for key, value in record.items():
        if key not in {"revision", "premium_cents", "incurred_cents", "amount_cents", "reverses_payment_id"}:
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{key} must be a non-empty string")
    result["revision"] = integer(record["revision"])
    if result["revision"] < 1:
        raise ValueError("revision must be positive")
    if date.fromisoformat(record["effective_at"]).isoformat() != record["effective_at"]:
        raise ValueError("effective_at must use YYYY-MM-DD")
    if source == "customers" and record["state"] not in {"NSW", "QLD", "VIC", "SA", "WA", "TAS", "ACT", "NT"}:
        raise ValueError("invalid Australian state")
    if source == "policies" and record["product"] not in {"Motor", "Home"}:
        raise ValueError("invalid product")
    if source == "claims" and record["status"] not in {"open", "closed"}:
        raise ValueError("invalid claim status")
    if source == "payments":
        if record["kind"] not in {"payment", "reversal"} or not isinstance(record["reverses_payment_id"], str):
            raise ValueError("invalid payment kind or reversal reference")
        if (record["kind"] == "reversal") != bool(record["reverses_payment_id"]):
            raise ValueError("reversal must reference an original payment; payment must not")
        if result["revision"] != 1:
            raise ValueError("ledger is append-only: use a reversal, not a payment revision")
    for key in ("premium_cents", "incurred_cents", "amount_cents"):
        if key in result:
            result[key] = integer(record[key])
            if result[key] < 0:
                raise ValueError(f"{key} must be nonnegative")
    return result


def validate_relationship(db: sqlite3.Connection, source: str, record: dict[str, Any]) -> None:
    if source != "customers":
        parent_source, parent_key = {"policies": ("customers", "customer_id"),
                                     "claims": ("policies", "policy_id"),
                                     "payments": ("claims", "claim_id")}[source]
        parent = db.execute("SELECT 1 FROM silver WHERE source=? AND entity_id=? AND effective_at<=?",
                            (parent_source, record[parent_key], record["effective_at"])).fetchone()
        if not parent:
            raise ValueError(f"missing effective parent {record[parent_key]}")
    if source != "payments":
        return
    if db.execute("SELECT 1 FROM silver WHERE source='payments' AND json_extract(payload,'$.reference')=?",
                  (record["reference"],)).fetchone():
        raise ValueError("duplicate bank transaction reference")
    if record["kind"] == "reversal":
        original = db.execute("SELECT payload FROM silver WHERE source='payments' AND entity_id=?",
                              (record["reverses_payment_id"],)).fetchone()
        if not original:
            raise ValueError("reversal original payment not found")
        payment = json.loads(original[0])
        if (payment["kind"] != "payment" or payment["claim_id"] != record["claim_id"]
                or payment["amount_cents"] != record["amount_cents"]):
            raise ValueError("reversal must exactly offset its original payment on the same claim")
        if db.execute("SELECT 1 FROM silver WHERE source='payments' "
                      "AND json_extract(payload,'$.reverses_payment_id')=?",
                      (record["reverses_payment_id"],)).fetchone():
            raise ValueError("payment already reversed")


@database_writer
def transform(db: sqlite3.Connection) -> None:
    with db:
        build_models(db)


def build_models(db: sqlite3.Connection) -> None:
    """Internal builder: caller owns the writer lock and publication transaction."""
    db.execute("DELETE FROM quarantine")
    db.execute("DELETE FROM silver")
    for source in FIELDS:
        rows = db.execute("SELECT b.raw_id,coalesce(c.payload,b.payload) AS payload FROM bronze b "
                          "LEFT JOIN corrections c ON c.raw_id=b.raw_id AND c.status='applied' "
                          "WHERE source=? ORDER BY b.raw_id", (source,))
        candidates: list[tuple[int, dict[str, Any]]] = []
        for row in rows:
            try:
                candidates.append((row["raw_id"], validate(source, json.loads(row["payload"]))))
            except (ValueError, TypeError) as error:
                db.execute("INSERT INTO quarantine VALUES (?,?)", (row["raw_id"], str(error)))
        candidates.sort(key=lambda item: (item[1]["effective_at"], item[1]["revision"], item[0]))
        for raw_id, record in candidates:
            try:
                validate_relationship(db, source, record)
                prior = db.execute("SELECT revision,effective_at FROM silver WHERE source=? "
                                   "AND entity_id=? ORDER BY revision DESC LIMIT 1",
                                   (source, record[IDS[source]])).fetchone()
                if prior and (record["revision"] <= prior[0] or record["effective_at"] <= prior[1]):
                    raise ValueError("conflicting revision or non-increasing effective date")
                db.execute("INSERT INTO silver VALUES (?,?,?,?,?,?)", (
                    source, record[IDS[source]], record["revision"], record["effective_at"],
                    json.dumps(record, sort_keys=True), raw_id))
            except ValueError as error:
                db.execute("INSERT INTO quarantine VALUES (?,?)", (raw_id, str(error)))
    drop_publication_objects(db)
    for filename in ("gold.sql", "operations.sql"):
        for statement in (SQL / filename).read_text(encoding="utf-8").split(";"):
            if statement.strip():
                db.execute(statement)
    quality_gate(db)



def drop_publication_objects(db: sqlite3.Connection) -> None:
    """Rebuild owned views/tables inside the caller's publication transaction.

    Legacy databases use views; optimised databases use indexed lookup snapshots.
    Inspect only fixed object names so upgrades and failed rebuilds are atomic.
    """
    if not db.in_transaction:
        raise RuntimeError("Publication replacement requires an active transaction")
    names = ("gold_finance", "gold_operations", "claim_balances", "reconciliation",
             "fact_payment", "fact_claim", "dim_policy", "dim_customer", "report_payment_totals")
    for name in names:
        row = db.execute("SELECT type FROM sqlite_master WHERE name=?", (name,)).fetchone()
        if row is not None:
            kind = row[0]
            if kind not in {"view", "table"}:
                raise RuntimeError(f"Unexpected publication object type: {name}")
            db.execute(f'DROP {kind.upper()} "{name}"')


def quality_gate(db: sqlite3.Connection) -> None:
    if db.execute("SELECT 1 FROM reconciliation WHERE unexplained_count!=0").fetchone():
        raise ValueError("Bronze to Silver count reconciliation failed")
    expected = db.execute("SELECT count(*),coalesce(sum(json_extract(payload,'$.incurred_cents')),0) "
                          "FROM silver s WHERE source='claims' AND revision=(SELECT max(revision) "
                          "FROM silver t WHERE t.source=s.source AND t.entity_id=s.entity_id)").fetchone()
    actual = db.execute("SELECT count(*),coalesce(sum(incurred_cents),0) FROM fact_claim").fetchone()
    if tuple(expected) != tuple(actual):
        raise ValueError("Silver to Gold count/amount reconciliation failed")
    expected_payment = db.execute("SELECT count(*),coalesce(sum(CASE WHEN json_extract(payload,'$.kind')="
                                  "'reversal' THEN -1 ELSE 1 END * json_extract(payload,'$.amount_cents')),0) "
                                  "FROM silver WHERE source='payments'").fetchone()
    actual_payment = db.execute("SELECT count(*),coalesce(sum(net_cents),0) FROM fact_payment").fetchone()
    paid_balances = db.execute("SELECT coalesce(sum(net_paid_cents),0) FROM claim_balances").fetchone()[0]
    if tuple(expected_payment) != tuple(actual_payment) or paid_balances != actual_payment[1]:
        raise ValueError("Payment ledger to Gold reconciliation failed")


@path_writer
def run(db_path: Path, root: Path, api_url: str, fail_after_pages: int | None = None) -> dict[str, Any]:
    db = connect(db_path)
    try:
        with db:
            cursor = db.execute("INSERT INTO runs(status) VALUES ('running')")
            run_id = cursor.lastrowid
            record_event(db, run_id, "sources", "started", {"message": "Ingestion run started"})
        try:
            ingest(db, root, api_url, fail_after_pages, run_id)
            with db:
                record_event(db, run_id, "silver", "started", {"message": "Validation and history modelling"})
            transform(db)
        except Exception as error:
            with db:
                db.execute("UPDATE runs SET status='failed',ended_at=CURRENT_TIMESTAMP,error=? WHERE run_id=?",
                           (str(error), run_id))
                record_event(db, run_id, "recovery", "failed", {"reason": str(error)})
            LOG.exception("pipeline_failed run_id=%s", run_id)
            raise
        with db:
            db.execute("UPDATE runs SET status='succeeded',ended_at=CURRENT_TIMESTAMP WHERE run_id=?", (run_id,))
            record_event(db, run_id, "quality", "passed", {"message": "Source counts and financial totals reconcile"})
            record_event(db, run_id, "gold", "published", {"message": "Facts, balances and history published"})
        result = summary(db)
        LOG.info("pipeline_succeeded run_id=%s claims=%s incurred_cents=%s",
                 run_id, result["claims"], result["incurred_cents"])
        return result
    finally:
        db.close()


def summary(db: sqlite3.Connection) -> dict[str, Any]:
    return {
        "bronze_records": db.execute("SELECT count(*) FROM bronze").fetchone()[0],
        "quarantined_records": db.execute("SELECT count(*) FROM quarantine").fetchone()[0],
        "customer_versions": db.execute("SELECT count(*) FROM dim_customer").fetchone()[0],
        "claims": db.execute("SELECT count(*) FROM fact_claim").fetchone()[0],
        "incurred_cents": db.execute("SELECT coalesce(sum(incurred_cents),0) FROM fact_claim").fetchone()[0],
        "operations": [dict(row) for row in db.execute("SELECT * FROM gold_operations ORDER BY state,status")],
        "reconciliation": [dict(row) for row in db.execute("SELECT * FROM reconciliation ORDER BY source")],
        "quarantine": [dict(row) for row in db.execute(
            "SELECT source,reason,count(*) AS records FROM quarantine JOIN bronze USING(raw_id) GROUP BY source,reason")],
        "runs": [dict(row) for row in db.execute("SELECT * FROM runs ORDER BY run_id DESC LIMIT 10")],
    }
