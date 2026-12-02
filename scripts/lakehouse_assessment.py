"""Isolated, repeatable migration, reconciliation, alert and restoration assessment.

Uses the real Delta protocol through delta-rs; Spark execution is a separate job.
No input database or Power BI export is modified. Never VACUUM assessment evidence.
"""

import argparse
import hashlib
import json
import shutil
import time
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

ROOT = Path(__file__).resolve().parents[1]
TABLES = ('dim_customer', 'dim_policy', 'dim_date', 'dim_claim', 'fact_claim', 'fact_payment',
          'mart_claim_balance')


def canonical(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat() if value.tzinfo else value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


def fingerprint(table):
    rows = sorted(json.dumps({k: canonical(v) for k, v in row.items()}, sort_keys=True,
                             separators=(',', ':'), default=str) for row in table.to_pylist())
    return {'rows': len(rows), 'sha256': hashlib.sha256('\n'.join(rows).encode()).hexdigest()}


def reconcile(expected, actual):
    left, right = fingerprint(expected), fingerprint(actual)
    if left != right:
        raise ValueError(f'Migration reconciliation failed: {left} != {right}')
    return left


def main():
    assessment_started = time.perf_counter()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--warehouse', type=Path, default=ROOT / 'data/reporting/warehouse.duckdb')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--report-data', type=Path, default=ROOT / 'powerbi/data')
    parser.add_argument('--evidence-dir', type=Path, default=ROOT / 'evidence')
    args = parser.parse_args()
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    out = args.output or ROOT / 'artifacts/lakehouse' / datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    out.mkdir(parents=True, exist_ok=False)
    events, alerts, results = [], [], {}
    checkpoint = out / 'checkpoint.json'

    def event(task, status, **details):
        entry = {'sequence': len(events) + 1, 'utc': datetime.now(timezone.utc).isoformat(),
                 'task': task, 'status': status, **details}
        events.append(entry)
        with (out / 'orchestration.jsonl').open('a', encoding='utf-8') as stream:
            stream.write(json.dumps(entry) + '\n')
        print(json.dumps(entry), flush=True)

    with duckdb.connect(str(args.warehouse), read_only=True) as db:
        # Freeze all source tables once. Recovery must use this same input snapshot.
        source = {name: db.execute(f'SELECT * FROM analytics.{name}').fetch_arrow_table() for name in TABLES}
    completed = {}

    def migrate(fail_after=None):
        nonlocal completed
        completed = json.loads(checkpoint.read_text()) if checkpoint.exists() else {}
        for name in TABLES:
            target = out / 'delta' / name
            if name in completed:
                reconcile(source[name], DeltaTable(str(target)).to_pyarrow_table())
                event(name, 'resumed_verified', version=DeltaTable(str(target)).version())
                continue
            started = time.perf_counter()
            event(name, 'started')
            write_deltalake(str(target), source[name], mode='error')
            completed[name] = reconcile(source[name], DeltaTable(str(target)).to_pyarrow_table())
            # Publish the checkpoint only after validating the committed Delta version.
            temporary = checkpoint.with_suffix('.tmp')
            temporary.write_text(json.dumps(completed, indent=2))
            temporary.replace(checkpoint)
            event(name, 'committed', seconds=time.perf_counter() - started, **completed[name])
            if name == fail_after:
                raise RuntimeError('Injected interruption after a durable table checkpoint')

    try:
        migrate(fail_after='dim_policy')
    except RuntimeError as exc:
        event('migration', 'failed_expected', message=str(exc))
    migrate()
    for name in TABLES:
        results[name] = reconcile(source[name], DeltaTable(str(out / 'delta' / name)).to_pyarrow_table())
    event('migration', 'reconciled', tables=len(results))
    negative_checks = {}
    claims = source['fact_claim']
    for case, changed in {
        'missing_record': claims.slice(1),
        'duplicate_record': pa.concat_tables([claims, claims.slice(0, 1)]),
        'schema_change': claims.drop(['claim_id']),
    }.items():
        try:
            reconcile(claims, changed)
        except ValueError:
            negative_checks[case] = 'detected'
        else:
            raise AssertionError(f'Undetected {case}')
    event('negative_quality_tests', 'passed', **negative_checks)

    # A disconnected backup copy, not just the same table's transaction history.
    backup = out / 'backup'
    shutil.copytree(out / 'delta', backup)
    for name in TABLES:
        reconcile(source[name], DeltaTable(str(backup / name)).to_pyarrow_table())
    event('backup', 'verified', tables=len(TABLES))
    target = out / 'delta/fact_claim'
    healthy_version = DeltaTable(str(target)).version()
    damaged_rows = source['fact_claim'].to_pylist()
    damaged_rows[0]['incurred_cents'] += 1
    write_deltalake(str(target), pa.Table.from_pylist(damaged_rows, schema=source['fact_claim'].schema),
                   mode='overwrite')
    try:
        reconcile(source['fact_claim'], DeltaTable(str(target)).to_pyarrow_table())
    except ValueError as exc:
        alerts.append({'type': 'reconciliation_failed', 'severity': 'critical', 'table': 'fact_claim',
                       'utc': datetime.now(timezone.utc).isoformat(), 'message': str(exc),
                       'delivery': 'local evidence only; no external notification'})
        event('quality_monitor', 'alert_fired', alert=alerts[-1])
    else:
        raise AssertionError('One-cent corruption was not detected')
    restore_started = time.perf_counter()
    DeltaTable(str(target)).restore(healthy_version)
    reconcile(source['fact_claim'], DeltaTable(str(target)).to_pyarrow_table())
    version_restore_seconds = time.perf_counter() - restore_started
    event('delta_restore', 'verified', seconds=version_restore_seconds,
          restored_from_version=healthy_version, current_version=DeltaTable(str(target)).version())
    restored = out / 'restored'
    restore_started = time.perf_counter()
    shutil.copytree(backup, restored)
    for name in TABLES:
        reconcile(source[name], DeltaTable(str(restored / name)).to_pyarrow_table())
    backup_restore_seconds = time.perf_counter() - restore_started
    event('backup_restore', 'verified', seconds=backup_restore_seconds, tables=len(TABLES))

    def total(name, field):
        return sum(r[field] for r in source[name].to_pylist())

    incurred = total('fact_claim', 'incurred_cents')
    paid = total('fact_payment', 'net_cents')
    balances = source['mart_claim_balance'].to_pylist()
    assert incurred == sum(r['incurred_cents'] for r in balances)
    assert paid == sum(r['net_paid_cents'] for r in balances)
    assert incurred - paid == sum(r['outstanding_cents'] for r in balances)
    # Compare real typed CSV reporting extracts with the warehouse on every common
    # column. Do not infer types: date keys, cents and IDs must match exactly as text.
    import csv
    report_reconciliation = {}
    for name in TABLES:
        with (args.report_data / f'{name}.csv').open(newline='', encoding='utf-8') as stream:
            reader = csv.DictReader(stream)
            exported = list(reader)
            columns = reader.fieldnames or []
        def csv_value(key, value):
            if value is None or value == '':
                return ''
            field_type = source[name].schema.field(key).type
            if pa.types.is_boolean(field_type):
                return str(value).lower()
            if pa.types.is_timestamp(field_type):
                parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
                return canonical(parsed)
            return str(value)

        exported = [{k: csv_value(k, v) for k, v in row.items()} for row in exported]
        expected = []
        for row in source[name].to_pylist():
            expected.append({k: csv_value(k, row[k]) for k in columns})
        assert sorted(json.dumps(r, sort_keys=True) for r in expected) == sorted(
            json.dumps(r, sort_keys=True) for r in exported), f'CSV mismatch: {name}'
        report_reconciliation[name] = len(exported)
    event('source_to_report', 'reconciled', tables=len(TABLES), incurred_cents=incurred, net_paid_cents=paid)
    summary = {'engine': 'delta-rs 1.2.1, real Delta tables; not a Databricks deployment',
               'assessment_seconds': time.perf_counter() - assessment_started,
               'run_directory': str(out), 'tables': results, 'report_csv_rows': report_reconciliation,
               'incurred_cents': incurred, 'net_paid_cents': paid, 'outstanding_cents': incurred - paid,
               'interruption_recovered': True, 'corruption_detected': True,
               'delta_version_restore_verified': True, 'backup_restore_verified': True,
               'negative_quality_checks': negative_checks,
               'version_restore_seconds': version_restore_seconds,
               'backup_restore_seconds': backup_restore_seconds, 'alerts': alerts,
               'orchestration': events, 'cloud_execution': False}
    (out / 'results.json').write_text(json.dumps(summary, indent=2))
    (args.evidence_dir / 'lakehouse-assessment.json').write_text(json.dumps(summary, indent=2))
    (args.evidence_dir / 'lakehouse-orchestration.jsonl').write_text((out / 'orchestration.jsonl').read_text())
    print('Assessment passed. Local timings describe this fixture only.')


if __name__ == '__main__':
    main()
