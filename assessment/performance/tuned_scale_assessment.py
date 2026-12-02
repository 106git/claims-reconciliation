"""Candidate-only adapters; original Meridian source and reporting SQL remain untouched."""

import argparse
import hashlib
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from scale_assessment import save, worker


def install_candidate(project, sql_folder, freeze_http=True):
    """Materialise transaction-owned lookup snapshots; preserve temporal predicates and financial grain."""
    sys.path.insert(0, str(project))
    import modernisation.pipeline as pipeline
    import modernisation.source_api as api

    if hasattr(pipeline, "drop_publication_objects"):
        raise RuntimeError("Historical candidate harness requires the pre-integration source commit 3ac21bf; use run_main.py for integrated main validation")
    sql_folder.mkdir(parents=True, exist_ok=False)
    for source in (project / "modernisation/sql").glob("*.sql"):
        text = source.read_text(encoding="utf-8")
        if source.name == "gold.sql":
            text = text.replace(
                "DROP VIEW IF EXISTS dim_customer", "DROP TABLE IF EXISTS dim_customer"
            )
            text = text.replace(
                "DROP VIEW IF EXISTS dim_policy", "DROP TABLE IF EXISTS dim_policy"
            )
            text = text.replace(
                "CREATE VIEW dim_customer AS", "CREATE TABLE dim_customer AS"
            )
            text = text.replace(
                "FROM silver WHERE source='customers';",
                "FROM silver WHERE source='customers';\n"
                "CREATE INDEX assessment_customer_lookup ON dim_customer(customer_id,valid_from);",
            )
        if source.name == "operations.sql":
            text = text.replace(
                "CREATE VIEW dim_policy AS", "CREATE TABLE dim_policy AS"
            )
            text = text.replace(
                "FROM silver WHERE source='policies';",
                "FROM silver WHERE source='policies';\n"
                "CREATE INDEX assessment_policy_lookup ON dim_policy(policy_id,valid_from);",
            )
            aggregate = "SELECT claim_id,sum(net_cents) AS net_paid_cents FROM fact_payment GROUP BY claim_id"
            old = (
                "FROM fact_claim f LEFT JOIN (\n    "
                + aggregate
                + "\n) p USING(claim_id);"
            )
            assert old in text
            text = text.replace(
                "CREATE VIEW claim_balances AS",
                "DROP TABLE IF EXISTS assessment_payment_totals;\nCREATE TABLE assessment_payment_totals AS "
                + aggregate
                + ";\nCREATE UNIQUE INDEX assessment_payment_claim ON assessment_payment_totals(claim_id);\n"
                "CREATE VIEW claim_balances AS",
            )
            text = text.replace(
                old,
                "FROM fact_claim f LEFT JOIN assessment_payment_totals p USING(claim_id);",
            )
        (sql_folder / source.name).write_text(text, encoding="utf-8")
    pipeline.SQL = sql_folder
    original_connect = pipeline.connect

    def indexed_connect(path):
        db = original_connect(path)
        db.execute(
            "CREATE INDEX IF NOT EXISTS assessment_reversal_origin ON "
            "silver(json_extract(payload,'$.reverses_payment_id')) WHERE source='payments'"
        )
        db.commit()
        return db

    pipeline.connect = indexed_connect
    if freeze_http:
        api.make_server = frozen_server


def frozen_server(root, port=0, fail_first=0, page_size=1000):
    if fail_first:
        raise ValueError(
            "This candidate benchmark does not claim transient failure testing"
        )
    records = json.loads((root / "claims.json").read_text(encoding="utf-8"))

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path != "/claims":
                self.send_error(404)
                return
            try:
                offset = int(parse_qs(parsed.query).get("offset", ["0"])[0])
                if offset < 0:
                    raise ValueError("negative")
            except ValueError:
                self.send_error(400)
                return
            body = json.dumps(
                {
                    "schema_version": 1,
                    "records": records[offset : offset + page_size],
                    "next_offset": min(offset + page_size, len(records)),
                    "has_more": offset + page_size < len(records),
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--project", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--claims", type=int, required=True)
    p.add_argument("--page-size", type=int, default=1000)
    args = p.parse_args()
    args.project = args.project.resolve()
    args.output = args.output.resolve()
    args.variant = "bulk"
    sys.path.insert(0, str(args.project))
    sql_folder = args.output.parent / (args.output.name + "-candidate-sql")
    install_candidate(args.project, sql_folder)
    try:
        worker(args)
    finally:
        result_path = args.output / "result.json"
        if result_path.exists():
            result = json.loads(result_path.read_text())
            result.update(
                variant="tuned_candidate",
                candidate_adapters=[
                    "bulk NDJSON warehouse handoff",
                    "partial reversal-reference index",
                    "immutable per-run HTTP source snapshot",
                    "indexed transaction-owned dimension and payment-total snapshots",
                ],
                candidate_sql_sha256={
                    p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in sql_folder.glob("*.sql")
                },
                semantic_boundary="Original validation and dbt SQL retained; temporal predicates and business rows checked; operational lookups are snapshots rebuilt inside publication transaction; frozen HTTP feed cannot observe mid-run file changes",
            )
            save(result_path, result)


if __name__ == "__main__":
    main()
