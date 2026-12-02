"""One-command, isolated contractor assessment with a dated and hashed evidence pack.

Run: python -m scripts.assessment --publish-local
Power BI Desktop refresh is a separate, explicitly recorded human/UI validation gate.
"""
import argparse
import csv
import hashlib
import json
import shutil
import subprocess
import sys
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile
from zoneinfo import ZoneInfo

from modernisation import operations
from modernisation.pipeline import connect

ROOT = Path(__file__).resolve().parents[1]


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, indent=2), encoding='utf-8')
    temporary.replace(path)


def snapshot(db, stage):
    finance = dict(db.execute('SELECT * FROM gold_finance').fetchone())
    return {'stage': stage, 'claims': finance['claims'], 'incurred_cents': finance['incurred_cents'],
            'net_paid_cents': finance['net_paid_cents'], 'outstanding_cents': finance['outstanding_cents'],
            'quarantined_records': db.execute('SELECT count(*) FROM quarantine').fetchone()[0],
            'bronze_records': db.execute('SELECT count(*) FROM bronze').fetchone()[0],
            'captured_utc': datetime.now(timezone.utc).isoformat()}


def worker(action, folder):
    db_path = folder / 'operational.sqlite'
    if action == 'ingestion':
        operations.demonstration(db_path, 'recovery')
        operations.demonstration(db_path, 'retry')
        with closing(connect(db_path)) as db:
            rows = [dict(row) for row in db.execute('SELECT * FROM pipeline_events ORDER BY event_id')]
            assert sum(row['status'] == 'retry' for row in rows) == 2
            assert any(row['status'] == 'failed' for row in rows)
            write_json(folder / 'evidence/ingestion-recovery.json', {
                'real_http_retries': 2, 'durable_interruption_recovered': True,
                'events': rows, 'runs': [dict(row) for row in db.execute('SELECT * FROM runs ORDER BY run_id')]})
            write_json(folder / 'baseline.json', snapshot(db, 'baseline'))
    elif action == 'correction':
        with closing(connect(db_path)) as db:
            bad = next(row for row in operations.exceptions(db) if 'CLM-REVIEW-001' in row['payload'])
            original = dict(db.execute('SELECT payload,digest FROM bronze WHERE raw_id=?', (bad['raw_id'],)).fetchone())
            payload = json.loads(bad['payload'])
            payload['incurred_cents'] = 125000
            correction = operations.propose(db, bad['raw_id'], payload,
                'Assessment: independently verified seeded negative valuation corrected to AUD 1250', 'operator-1')
            operations.review(db, correction, 'approve', 'reviewer-1')
            operations.replay(db, correction, 'operator-1')
            unchanged = dict(db.execute('SELECT payload,digest FROM bronze WHERE raw_id=?', (bad['raw_id'],)).fetchone())
            assert original == unchanged
            before = json.loads((folder / 'baseline.json').read_text())
            after = snapshot(db, 'corrected')
            assert after['claims'] == before['claims'] + 1
            assert after['incurred_cents'] == before['incurred_cents'] + 125000
            assert after['net_paid_cents'] == before['net_paid_cents']
            assert after['bronze_records'] == before['bronze_records']
            write_json(folder / 'corrected.json', after)
            write_json(folder / 'snapshots.json', [before, after])
            trace = {'claim_id': 'CLM-REVIEW-001', 'raw_id': bad['raw_id'],
                     'original_cents': json.loads(original['payload'])['incurred_cents'],
                     'corrected_cents': 125000, 'original_digest': original['digest'],
                     'original_preserved': True, 'proposed_by': 'operator-1', 'reviewed_by': 'reviewer-1',
                     'status': 'applied', 'correction_id': correction}
            write_json(folder / 'evidence/source-correction.json', trace)
            for stage in ('before-report', 'after-report'):
                output = folder / stage
                output.mkdir(exist_ok=True)
                with (output / 'correction_trace.csv').open('w', newline='', encoding='utf-8') as stream:
                    writer = csv.DictWriter(stream, fieldnames=list(trace))
                    writer.writeheader()
                    writer.writerow(trace)
            # The baseline control remains the baseline SQL snapshot. Both folders
            # share historical before/after observations, while facts are distinct.
            for stage in ('before-report', 'after-report'):
                with (folder / stage / 'assessment_snapshots.csv').open('w', newline='', encoding='utf-8') as stream:
                    writer = csv.DictWriter(stream, fieldnames=list(before))
                    writer.writeheader()
                    writer.writerows([before, after])


def package(folder, proof=None):
    manifest_path = folder / 'assessment.json'
    manifest = json.loads(manifest_path.read_text())
    if proof:
        observed = json.loads(proof.read_text())
        if observed.get('assessment_run_id') != manifest['run_id'] or not observed.get('native_dax_verified'):
            raise ValueError('Native Power BI verification must identify this run and confirm observed DAX')
        for stage in ('before', 'after'):
            expected = json.loads((folder / ('baseline.json' if stage == 'before' else 'corrected.json')).read_text())
            for field in ('claims', 'incurred_cents', 'net_paid_cents', 'outstanding_cents'):
                if observed[stage][field] != expected[field]:
                    raise ValueError(f'Power BI observation mismatch: {stage}/{field}')
        native = ROOT / 'powerbi/Meridian-Assessment.pbix'
        if observed.get('native_report_sha256'):
            if hashlib.sha256(native.read_bytes()).hexdigest() != observed['native_report_sha256']:
                raise ValueError('Native report hash does not match the observed verification')
            with ZipFile(native) as report:
                if report.testzip() is not None or 'DataModel' not in report.namelist():
                    raise ValueError('Expected a genuine imported-model PBIX artifact')
            shutil.copy2(native, folder / 'evidence/Meridian-Assessment.pbix')
        for name, digest in observed.get('screenshots', {}).items():
            if Path(name).name != name or Path(name).suffix.lower() not in {'.png', '.jpg'}:
                raise ValueError('Screenshot references must be local evidence image filenames')
            screenshot = ROOT / 'evidence' / name
            if hashlib.sha256(screenshot.read_bytes()).hexdigest() != digest:
                raise ValueError(f'Screenshot digest changed: {name}')
            shutil.copy2(screenshot, folder / 'evidence' / name)
        write_json(folder / 'evidence/powerbi-verification.json', observed)
        manifest['power_bi'] = {'desktop_refresh': 'observed_before_and_after', 'native_dax_verified': True}
    walkthrough = ROOT / 'docs/five-minute-demonstration.md'
    if walkthrough.exists():
        shutil.copy2(walkthrough, folder / 'evidence/five-minute-demonstration.md')
    readme = folder / 'README.txt'
    readme.write_text(
        f'Meridian contractor assessment: {manifest["run_id"]}\nStatus: {manifest["status"]}\n'
        'Local synthetic data only. This ZIP is an evidence pack, not a cloud deployment.\n'
        'assessment.json lists command outcomes, logs, timings and SHA-256 file inventory.\n'
        'before-report/ and after-report/ are the actual dbt CSV outputs from this run.\n'
        'If the native report is attached, open evidence/Meridian-Assessment.pbix in Power BI Desktop.\n'
        'When moving machines, set its DataFolder Power Query parameter to the extracted after-report directory.\n'
        'Point to before-report to replay the baseline, refresh, then after-report and refresh again.\n'
        f'Native DAX verification for this pack: {manifest.get("power_bi", {}).get("native_dax_verified", False)}\n'
        'Review evidence/powerbi-verification.json and screenshots for an observed Desktop gate.\n'
        'The reusable source project is delivered separately; working databases and JVM runtimes are excluded.\n',
        encoding='utf-8')
    selected = []
    for name in ('evidence', 'logs', 'before-report', 'after-report', 'dbt-before', 'dbt-after'):
        selected.extend(p for p in (folder / name).rglob('*') if p.is_file())
    selected.extend(p for p in folder.glob('*.json') if p.name != 'assessment.json')
    selected.append(readme)
    inventory = {p.relative_to(folder).as_posix(): {'bytes': p.stat().st_size,
                 'sha256': hashlib.sha256(p.read_bytes()).hexdigest()} for p in sorted(selected)}
    manifest['inventory'] = inventory
    write_json(manifest_path, manifest)
    target = folder.with_suffix('.zip')
    with ZipFile(target, 'w', ZIP_DEFLATED) as archive:
        for p in [manifest_path, *selected]:
            archive.write(p, folder.name + '/' + p.relative_to(folder).as_posix())
    with ZipFile(target) as archive:
        assert archive.testzip() is None
    print(f'Evidence pack: {target}', flush=True)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--publish-local', action='store_true', help='Publish passing result JSON and report CSV snapshots locally')
    parser.add_argument('--worker', choices=['ingestion', 'correction'], help=argparse.SUPPRESS)
    parser.add_argument('--run-dir', type=Path)
    parser.add_argument('--package-only', action='store_true')
    parser.add_argument('--attach-powerbi', type=Path)
    args = parser.parse_args()
    if args.worker:
        if not args.run_dir:
            parser.error('--worker requires --run-dir')
        worker(args.worker, args.run_dir)
        return
    if args.package_only:
        if not args.run_dir:
            parser.error('--package-only requires --run-dir')
        manifest = package(args.run_dir, args.attach_powerbi)
        latest = ROOT / 'evidence/assessment-latest.json'
        if latest.exists() and json.loads(latest.read_text()).get('run_id') == manifest['run_id']:
            write_json(latest, manifest)
        return
    now = datetime.now(ZoneInfo('Australia/Brisbane'))
    run_id = now.strftime('%Y-%m-%d_%H%M%S_%f_AEST')
    folder = ROOT / 'artifacts/assessments' / run_id
    folder.mkdir(parents=True, exist_ok=False)
    for name in ('logs', 'evidence'):
        (folder / name).mkdir()
    evidence = folder / 'evidence'
    db, warehouse = folder / 'operational.sqlite', folder / 'warehouse.duckdb'
    report_args = ['--db', str(db), '--warehouse', str(warehouse)]
    steps = [
        ('ingestion_failure_and_retry', ['-m', 'scripts.assessment', '--worker', 'ingestion', '--run-dir', str(folder)]),
        ('baseline_dbt', ['-m', 'scripts.reporting', *report_args, '--full-refresh', '--output', str(folder / 'before-report'),
                          '--evidence-dir', str(evidence / 'before'), '--target-path', str(folder / 'dbt-before')]),
        ('approved_source_correction', ['-m', 'scripts.assessment', '--worker', 'correction', '--run-dir', str(folder)]),
        ('corrected_dbt', ['-m', 'scripts.reporting', *report_args, '--output', str(folder / 'after-report'),
                           '--evidence-dir', str(evidence), '--target-path', str(folder / 'dbt-after'),
                           '--snapshots-json', str(folder / 'snapshots.json')]),
        ('spark_exact_reconciliation_and_replay', ['-m', 'scripts.spark_assessment', '--warehouse', str(warehouse),
                                                  '--output-root', str(folder / 'spark'), '--evidence-dir', str(evidence)]),
        ('http_access_controls', ['-m', 'scripts.access_assessment', '--evidence-dir', str(evidence)]),
        ('delta_migration_alert_and_restore', ['-m', 'scripts.lakehouse_assessment', '--warehouse', str(warehouse),
             '--output', str(folder / 'delta-recovery'), '--report-data', str(folder / 'after-report'),
             '--evidence-dir', str(evidence)]),
        ('regression_tests', ['-m', 'unittest', 'discover', '-s', 'tests', '-v']),
        ('ruff', ['-m', 'ruff', 'check', '.']), ('typing', ['-m', 'mypy', 'modernisation'])]
    manifest = {'run_id': run_id, 'timezone': 'Australia/Brisbane', 'started': now.isoformat(),
                'scope': 'Local synthetic contractor assessment; not hosted CI or a cloud deployment',
                'status': 'running', 'steps': [],
                'power_bi': {'desktop_refresh': 'manual_required', 'native_dax_verified': False}}
    write_json(folder / 'assessment.json', manifest)
    try:
        for name, command in steps:
            print(f'START {name}', flush=True)
            started = time.perf_counter()
            log_path = folder / 'logs' / f'{name}.txt'
            with log_path.open('w', encoding='utf-8') as log:
                result = subprocess.run([sys.executable, *command], cwd=ROOT, stdout=log,
                                        stderr=subprocess.STDOUT, timeout=900)
            entry = {'name': name, 'exit_code': result.returncode, 'seconds': time.perf_counter() - started,
                     'command': ['python', *command], 'log': log_path.relative_to(folder).as_posix()}
            manifest['steps'].append(entry)
            write_json(folder / 'assessment.json', manifest)
            if result.returncode:
                raise RuntimeError(f'{name} failed; inspect {log_path}')
            print(f'PASS {name} ({entry["seconds"]:.2f}s)', flush=True)
        before = json.loads((evidence / 'before/reporting-build.json').read_text())['exported']
        after = json.loads((evidence / 'reporting-build.json').read_text())['exported']
        assert after['claims'] == before['claims'] + 1
        assert after['incurred_cents'] - before['incurred_cents'] == 125000
        manifest.update(status='passed', finished=datetime.now(ZoneInfo('Australia/Brisbane')).isoformat(),
                        reporting_before=before, reporting_after=after,
                        observed_change={'claims': 1, 'incurred_cents': 125000, 'net_paid_cents': 0})
        write_json(folder / 'assessment.json', manifest)
        if args.publish_local:
            # Keep default reporting tools aligned with the published CSV snapshot.
            # Preserve the previous local reporting database; operational app state is untouched.
            published_warehouse = ROOT / 'data/reporting/warehouse.duckdb'
            published_warehouse.parent.mkdir(parents=True, exist_ok=True)
            if published_warehouse.exists():
                prior = folder / 'prior-reporting'
                prior.mkdir(exist_ok=True)
                shutil.copy2(published_warehouse, prior / 'warehouse.duckdb')
            temporary_warehouse = published_warehouse.with_suffix('.tmp')
            shutil.copy2(warehouse, temporary_warehouse)
            temporary_warehouse.replace(published_warehouse)
            for source, destination in [(folder / 'before-report', ROOT / 'powerbi/baseline-data'),
                                        (folder / 'after-report', ROOT / 'powerbi/data')]:
                destination.mkdir(parents=True, exist_ok=True)
                for path in source.glob('*'):
                    shutil.copy2(path, destination / path.name)
            for path in evidence.glob('*'):
                if path.is_file():
                    shutil.copy2(path, ROOT / 'evidence' / path.name)
            write_json(ROOT / 'evidence/assessment-latest.json', manifest)
        manifest = package(folder)
        if args.publish_local:
            write_json(ROOT / 'evidence/assessment-latest.json', manifest)
        print(f'PASS assessment {run_id}; Desktop DAX gate still requires explicit refresh and verification.', flush=True)
    except Exception as exc:
        manifest.update(status='failed', error=str(exc))
        write_json(folder / 'assessment.json', manifest)
        package(folder)
        raise


if __name__ == '__main__':
    main()
