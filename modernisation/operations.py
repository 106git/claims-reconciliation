"""Control-centre queries and an auditable, two-person correction workflow."""

import json
import sqlite3
import threading
from contextlib import closing
from pathlib import Path
from typing import Any

from modernisation.coordination import database_writer, path_writer
from modernisation.fixtures import generate_operations
from modernisation.pipeline import IDS, SQL, build_models, connect, record_event, run, summary, validate
from modernisation.source_api import make_server

ACTORS = {"operator-1": "operator", "reviewer-1": "reviewer", "viewer-1": "viewer"}


def audit(db: sqlite3.Connection, actor: str, action: str, target: str, details: dict[str, Any]) -> None:
    db.execute("INSERT INTO audit_log(actor,action,target,details) VALUES (?,?,?,?)",
               (actor, action, target, json.dumps(details)))


def require_role(actor: str, role: str) -> None:
    if ACTORS.get(actor) != role:
        raise PermissionError(f"This action requires the {role} demo role")


def overview(db: sqlite3.Connection) -> dict[str, Any]:
    published = bool(db.execute("SELECT 1 FROM sqlite_master WHERE name='gold_finance'").fetchone())
    result = summary(db) if published else {"claims": 0, "bronze_records": 0, "quarantined_records": 0,
                                          "operations": [], "reconciliation": [], "runs": []}
    result["finance"] = dict(db.execute("SELECT * FROM gold_finance").fetchone()) if published else None
    result["payments"] = db.execute("SELECT count(*) FROM fact_payment").fetchone()[0] if published else 0
    result["reversals"] = db.execute("SELECT count(*) FROM fact_payment WHERE kind='reversal'").fetchone()[0] if published else 0
    result["corrections"] = [dict(row) for row in db.execute("SELECT status,count(*) AS records FROM corrections GROUP BY status")]
    result["checkpoints"] = [dict(row) for row in db.execute("SELECT * FROM checkpoints")]
    result["events"] = [dict(row) for row in db.execute("SELECT * FROM pipeline_events ORDER BY event_id")]
    result["audit"] = [dict(row) for row in db.execute("SELECT * FROM audit_log ORDER BY audit_id DESC LIMIT 100")]
    result["states"] = [row[0] for row in db.execute("SELECT DISTINCT state FROM fact_claim ORDER BY state")] if published else []
    if published:
        result["by_product"] = [dict(row) for row in db.execute(
            "SELECT product,count(*) AS claims,sum(incurred_cents) AS incurred_cents,"
            "sum(net_paid_cents) AS net_paid_cents,sum(outstanding_cents) AS outstanding_cents "
            "FROM claim_balances GROUP BY product")]
        result["policy_versions"] = db.execute("SELECT count(*) FROM dim_policy").fetchone()[0]
    return result


def list_claims(db: sqlite3.Connection, query: str = "", state: str = "", financial: str = "",
                page: int = 1) -> dict[str, Any]:
    if page < 1:
        raise ValueError("Page must be positive")
    pattern = "%" + query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
    where = ("WHERE (claim_id LIKE ? ESCAPE '\\' OR customer_name LIKE ? ESCAPE '\\' "
             "OR policy_id LIKE ? ESCAPE '\\') AND (?='' OR state=?) "
             "AND (?='' OR financial_status=?)")
    parameters = (pattern, pattern, pattern, state, state, financial, financial)
    total = db.execute("SELECT count(*) FROM claim_balances " + where, parameters).fetchone()[0]
    rows = db.execute("SELECT * FROM claim_balances " + where + " ORDER BY claim_id LIMIT 30 OFFSET ?",
                      (*parameters, (page - 1) * 30))
    return {"records": [dict(row) for row in rows], "total": total, "page": page, "page_size": 30}


def lineage_record(db: sqlite3.Connection, raw_id: int) -> dict[str, Any]:
    raw = db.execute("SELECT * FROM bronze WHERE raw_id=?", (raw_id,)).fetchone()
    if not raw:
        raise ValueError("Source record not found")
    result = dict(raw)
    result["payload"] = json.loads(result["payload"])
    result["corrections"] = [dict(row) for row in db.execute(
        "SELECT * FROM corrections WHERE raw_id=? ORDER BY correction_id", (raw_id,))]
    return result


def claim_trace(db: sqlite3.Connection, claim_id: str) -> dict[str, Any]:
    fact = db.execute("SELECT * FROM claim_balances WHERE claim_id=?", (claim_id,)).fetchone()
    if not fact:
        raise ValueError("Published claim not found")
    revisions = [dict(row) for row in db.execute(
        "SELECT * FROM silver WHERE source='claims' AND entity_id=? ORDER BY revision", (claim_id,))]
    policies = [dict(row) for row in db.execute("SELECT * FROM dim_policy WHERE policy_id=? ORDER BY revision",
                                               (fact["policy_id"],))]
    customers = [dict(row) for row in db.execute("SELECT * FROM dim_customer WHERE customer_id=? ORDER BY revision",
                                                (fact["customer_id"],))]
    payments = [dict(row) for row in db.execute("SELECT * FROM fact_payment WHERE claim_id=? ORDER BY payment_date,payment_id",
                                               (claim_id,))]
    raw_ids = {row["raw_id"] for row in [*revisions, *policies, *payments]}
    raw_ids.update(row[0] for row in db.execute("SELECT raw_id FROM silver WHERE source='customers' AND entity_id=?",
                                               (fact["customer_id"],)))
    return {"claim": dict(fact), "revisions": revisions, "policies": policies, "customers": customers,
            "payments": payments, "lineage": [lineage_record(db, raw_id) for raw_id in sorted(raw_ids)],
            "models": ["bronze → strict contracts → silver", "dim_policy + dim_customer (effective dated)",
                       "fact_claim + fact_payment → claim_balances → gold_finance"]}


def exceptions(db: sqlite3.Connection) -> list[dict[str, Any]]:
    return [dict(row) for row in db.execute(
        "SELECT q.raw_id,b.source,b.digest,b.payload,b.ingested_at,q.reason,"
        "c.correction_id,c.status AS correction_status,c.proposed_by,c.reviewed_by,c.payload AS proposed_payload "
        "FROM quarantine q JOIN bronze b USING(raw_id) LEFT JOIN corrections c ON c.raw_id=q.raw_id "
        "AND c.status IN ('proposed','approved','applied') ORDER BY b.source,q.raw_id")]


@database_writer
def propose(db: sqlite3.Connection, raw_id: int, payload: dict[str, Any], reason: str, actor: str) -> int:
    require_role(actor, "operator")
    if len(reason.strip()) < 8:
        raise ValueError("Explain the correction in at least eight characters")
    original = db.execute("SELECT b.source,b.payload FROM bronze b JOIN quarantine q USING(raw_id) WHERE raw_id=?",
                          (raw_id,)).fetchone()
    if not original:
        raise ValueError("Only a currently quarantined record may be corrected")
    validated = validate(original["source"], payload)
    prior = json.loads(original["payload"])
    key = IDS[original["source"]]
    if validated[key] != prior[key] or validated["revision"] != int(prior["revision"]):
        raise ValueError("A correction cannot change entity identity or revision")
    with db:
        cursor = db.execute("INSERT INTO corrections(raw_id,payload,reason,proposed_by,status) VALUES (?,?,?,?,'proposed')",
                            (raw_id, json.dumps(validated, sort_keys=True), reason.strip(), actor))
        correction_id = cursor.lastrowid
        assert correction_id is not None
        audit(db, actor, "correction_proposed", str(correction_id), {"raw_id": raw_id, "reason": reason})
        record_event(db, None, "exceptions", "proposed", {"correction_id": correction_id, "raw_id": raw_id})
    return correction_id


@database_writer
def review(db: sqlite3.Connection, correction_id: int, decision: str, actor: str) -> None:
    require_role(actor, "reviewer")
    if decision not in {"approve", "reject"}:
        raise ValueError("Decision must be approve or reject")
    row = db.execute("SELECT * FROM corrections WHERE correction_id=?", (correction_id,)).fetchone()
    if not row or row["status"] != "proposed":
        raise ValueError("Only a proposed correction may be reviewed")
    if row["proposed_by"] == actor:
        raise PermissionError("Proposer cannot approve their own correction")
    status = "approved" if decision == "approve" else "rejected"
    with db:
        db.execute("UPDATE corrections SET status=?,reviewed_by=?,reviewed_at=CURRENT_TIMESTAMP WHERE correction_id=?",
                   (status, actor, correction_id))
        audit(db, actor, "correction_" + status, str(correction_id), {"raw_id": row["raw_id"]})
        record_event(db, None, "exceptions", status, {"correction_id": correction_id})


@database_writer
def replay(db: sqlite3.Connection, correction_id: int, actor: str) -> dict[str, Any]:
    require_role(actor, "operator")
    row = db.execute("SELECT * FROM corrections WHERE correction_id=?", (correction_id,)).fetchone()
    if not row:
        raise ValueError("Correction not found")
    if row["status"] == "applied":
        return {"already_applied": True, "summary": overview(db)}
    if row["status"] != "approved":
        raise ValueError("Replay requires independent approval")
    try:
        with db:
            db.execute("UPDATE corrections SET status='applied',applied_at=CURRENT_TIMESTAMP WHERE correction_id=?",
                       (correction_id,))
            build_models(db)
            rejected = db.execute("SELECT reason FROM quarantine WHERE raw_id=?", (row["raw_id"],)).fetchone()
            if rejected:
                raise ValueError("Replay still fails validation: " + rejected[0])
            audit(db, actor, "correction_applied", str(correction_id), {"raw_id": row["raw_id"]})
            record_event(db, None, "gold", "corrected", {"correction_id": correction_id,
                                                        "message": "Approved correction published atomically"})
    except (ValueError, sqlite3.Error) as error:
        with db:
            audit(db, actor, "replay_failed", str(correction_id), {"reason": str(error)})
            record_event(db, None, "recovery", "failed", {"reason": str(error), "correction_id": correction_id})
        raise
    return {"already_applied": False, "summary": overview(db)}


def model_catalog() -> dict[str, Any]:
    return {"sql": {name: (SQL / name).read_text(encoding="utf-8") for name in ("gold.sql", "operations.sql")},
            "contracts": {"money": "Integer AUD cents", "history": "Half-open effective intervals",
                          "ledger": "Append-only payments with exact compensating reversals",
                          "corrections": "Original Bronze preserved; approved overlays only"}}


@path_writer
def demonstration(db_path: Path, scenario: str, claim_count: int = 1200) -> dict[str, Any]:
    if scenario not in {"normal", "retry", "recovery"}:
        raise ValueError("Unknown demonstration scenario")
    root = db_path.parent / "operations-sources"
    generate_operations(root, claim_count)
    with closing(connect(db_path)) as db, db:
        prior = db.execute("SELECT offset FROM checkpoints WHERE source='claims'").fetchone()
        # Explicit synthetic journal replay lets every demonstration exercise real pages.
        db.execute("DELETE FROM checkpoints WHERE source='claims'")
        audit(db, "demo-runner", "synthetic_journal_replay", scenario,
              {"previous_offset": prior[0] if prior else 0, "claim_count": claim_count})
    server = make_server(root, 0, fail_first=2 if scenario == "retry" else 0, page_size=100)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}"
    try:
        if scenario == "recovery":
            try:
                run(db_path, root, url, fail_after_pages=1)
            except RuntimeError as error:
                if "Injected failure" not in str(error):
                    raise
            run(db_path, root, url)
        else:
            run(db_path, root, url)
        with closing(connect(db_path)) as db:
            return overview(db)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
