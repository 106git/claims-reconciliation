"""Build the genuine dbt warehouse and export its dimensional tables for Power BI."""

import argparse
import csv
import json
import os
import sqlite3
import subprocess
import sys
import time
import tempfile
from contextlib import closing
from pathlib import Path

import duckdb

from modernisation.pipeline import connect, quality_gate

ROOT = Path(__file__).resolve().parents[1]


def prepare(sqlite_path: Path, warehouse_path: Path) -> dict[str, int]:
    """Stream a consistent source snapshot and atomically replace the raw handoff."""
    warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    count = accepted = 0
    try:
        with closing(connect(sqlite_path)) as source:
            source.execute("BEGIN")
            quality_gate(source)
            rows = source.execute(
                "SELECT b.raw_id,b.source,b.payload AS original_payload,"
                "coalesce(s.payload,b.payload) AS effective_payload,"
                "s.raw_id IS NOT NULL AS accepted,q.reason AS rejection_reason,b.digest "
                "FROM bronze b LEFT JOIN silver s USING(raw_id) "
                "LEFT JOIN quarantine q USING(raw_id) ORDER BY b.raw_id"
            )
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", delete=False,
                    dir=warehouse_path.parent, prefix=".meridian-handoff-", suffix=".ndjson") as stream:
                temporary = Path(stream.name)
                for row in rows:
                    record = dict(row)
                    record["accepted"] = bool(record["accepted"])
                    stream.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
                    count += 1
                    accepted += record["accepted"]
        with duckdb.connect(str(warehouse_path)) as warehouse:
            warehouse.execute("BEGIN TRANSACTION")
            try:
                warehouse.execute("CREATE SCHEMA IF NOT EXISTS raw")
                if count == 0:
                    warehouse.execute(
                        "CREATE OR REPLACE TABLE raw.bronze (raw_id BIGINT,source VARCHAR,"
                        "original_payload JSON,effective_payload JSON,accepted BOOLEAN,"
                        "rejection_reason VARCHAR,digest VARCHAR)"
                    )
                else:
                    warehouse.execute(
                        "CREATE OR REPLACE TABLE raw.bronze AS SELECT raw_id,source,"
                        "original_payload::JSON AS original_payload,effective_payload::JSON AS effective_payload,"
                        "accepted,rejection_reason,digest FROM read_json(?,columns={raw_id:'BIGINT',source:'VARCHAR',"
                        "original_payload:'VARCHAR',effective_payload:'VARCHAR',accepted:'BOOLEAN',"
                        "rejection_reason:'VARCHAR',digest:'VARCHAR'})", [str(temporary)]
                    )
                warehouse.execute("COMMIT")
            except Exception:
                warehouse.execute("ROLLBACK")
                raise
        return {"raw_records": count, "accepted_versions": accepted}
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def build(warehouse_path: Path, full_refresh: bool = False, target_path: Path | None = None) -> dict:
    """Run dbt in its own process so adapter handles and environment cannot leak."""
    target = (target_path or ROOT / 'reporting/target').resolve()
    env = os.environ.copy()
    env.update(MERIDIAN_WAREHOUSE_PATH=str(warehouse_path.resolve()),
               DBT_SEND_ANONYMOUS_USAGE_STATS='false', DO_NOT_TRACK='1',
               DBT_LOG_PATH=str(target.parent / 'dbt-logs'))
    args = [sys.executable, '-m', 'dbt.cli.main', 'build', '--project-dir', str(ROOT / 'reporting'),
            '--profiles-dir', str(ROOT / 'reporting'), '--target-path', str(target)]
    if full_refresh:
        args.append('--full-refresh')
    result = subprocess.run(args, cwd=ROOT, env=env, timeout=900)
    if result.returncode:
        raise RuntimeError(f'dbt build failed with exit {result.returncode}; inspect {target.parent / "dbt-logs"}')
    return json.loads((target / 'run_results.json').read_text(encoding='utf-8'))


def export(warehouse_path: Path, output: Path) -> dict:
    output.mkdir(parents=True, exist_ok=True)
    tables = ["dim_customer", "dim_policy", "dim_date", "dim_claim", "fact_claim", "fact_payment", "mart_claim_balance"]
    with duckdb.connect(str(warehouse_path)) as warehouse:
        counts = {}
        for name in tables:
            path = (output / (name + ".csv")).resolve().as_posix().replace("'", "''")
            warehouse.execute(f"COPY (SELECT * FROM analytics.{name}) TO '{path}' (HEADER, DELIMITER ',')")
            counts[name] = warehouse.execute(f"SELECT count(*) FROM analytics.{name}").fetchone()[0]
        totals = warehouse.execute("SELECT count(*),coalesce(sum(incurred_cents),0),coalesce(sum(net_paid_cents),0),coalesce(sum(outstanding_cents),0) "
                                   "FROM analytics.mart_claim_balance").fetchone()
    result = {"tables": counts, "claims": totals[0], "incurred_cents": totals[1],
              "net_paid_cents": totals[2], "outstanding_cents": totals[3]}
    (output / "export-manifest.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def optimisation(sqlite_path: Path) -> dict:
    query = "SELECT entity_id FROM silver WHERE source='payments' AND json_extract(payload,'$.reference')=?"
    with closing(connect(sqlite_path)) as source, closing(sqlite3.connect(":memory:")) as experiment:
        source.backup(experiment)
        experiment.execute("DROP INDEX IF EXISTS silver_bank_reference")
        before_plan = [row[3] for row in experiment.execute("EXPLAIN QUERY PLAN " + query, ("BANK-000900",))]
        started = time.perf_counter()
        before_rows = [experiment.execute(query, ("BANK-000900",)).fetchall() for _ in range(200)]
        before_seconds = time.perf_counter() - started
        experiment.execute("CREATE INDEX silver_bank_reference ON silver(json_extract(payload,'$.reference')) "
                           "WHERE source='payments'")
        after_plan = [row[3] for row in experiment.execute("EXPLAIN QUERY PLAN " + query, ("BANK-000900",))]
        started = time.perf_counter()
        after_rows = [experiment.execute(query, ("BANK-000900",)).fetchall() for _ in range(200)]
        after_seconds = time.perf_counter() - started
        assert before_rows == after_rows
    return {"query": query, "parameter": "BANK-000900", "repetitions": 200,
            "before_plan": before_plan, "after_plan": after_plan, "before_seconds": before_seconds,
            "after_seconds": after_seconds, "identical_results": True,
            "scope": "Local synthetic fixture micro-experiment in an isolated in-memory copy; not a production benchmark"}


def export_controls(sqlite_path: Path, output: Path, snapshots: Path | None = None) -> None:
    """Independent operational SQL controls, imported as disconnected Power BI tables."""
    with closing(connect(sqlite_path)) as db:
        controls = dict(db.execute('SELECT * FROM gold_finance').fetchone())
        controls['bronze_records'] = db.execute('SELECT count(*) FROM bronze').fetchone()[0]
        controls['quarantined_records'] = db.execute('SELECT count(*) FROM quarantine').fetchone()[0]
    with (output / 'report_controls.csv').open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(controls))
        writer.writeheader()
        writer.writerow(controls)
    with (output / 'reconciliation_metric.csv').open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['metric'])
        writer.writerows([[name] for name in ('Claim count', 'Incurred AUD', 'Net paid AUD', 'Outstanding AUD')])
    if snapshots:
        entries = json.loads(snapshots.read_text())
        with (output / 'assessment_snapshots.csv').open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(entries[0]))
            writer.writeheader()
            writer.writerows(entries)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", type=Path, default=ROOT / "data/control-centre/warehouse.sqlite")
    parser.add_argument("--warehouse", type=Path, default=ROOT / "data/reporting/warehouse.duckdb")
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument('--output', type=Path, default=ROOT / 'powerbi/data')
    parser.add_argument('--evidence-dir', type=Path, default=ROOT / 'evidence')
    parser.add_argument('--target-path', type=Path)
    parser.add_argument('--snapshots-json', type=Path)
    args = parser.parse_args()
    prepared = prepare(args.db, args.warehouse)
    results = build(args.warehouse, args.full_refresh, args.target_path)
    exported = export(args.warehouse, args.output)
    export_controls(args.db, args.output, args.snapshots_json)
    evidence = {"prepared": prepared, "exported": exported,
                "dbt_results": [{"node": r["unique_id"], "status": r["status"]} for r in results["results"]],
                "optimisation": optimisation(args.db)}
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    (args.evidence_dir / 'reporting-build.json').write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(json.dumps({"prepared": prepared, "exported": exported}, indent=2))


if __name__ == "__main__":
    main()
