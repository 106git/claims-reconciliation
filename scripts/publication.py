"""Versioned reporting publication with an atomic, validated release pointer.

Consumers resolve current.json once and pin that immutable version for the whole
refresh. Existing flat Power BI exports remain legacy snapshots, not this protocol.
"""
import argparse
from contextlib import closing
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
from datetime import datetime, timezone
from uuid import uuid4

import duckdb

from modernisation.coordination import writer_lock
from scripts.reporting import ROOT, build, export, export_controls, optimisation, prepare

TABLES = ('dim_customer', 'dim_policy', 'dim_date', 'dim_claim', 'fact_claim', 'fact_payment', 'mart_claim_balance')
RELEASE_ID = re.compile(r'\d{8}T\d{12}Z-[a-f0-9]{12}')
FINANCE = ('claims', 'incurred_cents', 'net_paid_cents', 'outstanding_cents')


def digest(path):
    with path.open('rb') as stream:
        h = hashlib.file_digest(stream, 'sha256')
    return h.hexdigest()


def write_json(path, content):
    with path.open('x', encoding='utf-8') as stream:
        json.dump(content, stream, indent=2)
        stream.flush()
        os.fsync(stream.fileno())


def _version_path(root, release_id):
    if not isinstance(release_id, str) or not RELEASE_ID.fullmatch(release_id):
        raise ValueError('Invalid reporting release ID')
    versions = root / 'versions'
    if versions.is_symlink() or versions.resolve().parent != root.resolve():
        raise ValueError('Reporting versions must remain within their release root')
    versions = versions.resolve()
    path = versions / release_id
    if path.resolve().parent != versions or path.is_symlink():
        raise ValueError('Reporting version must remain within its release root')
    return path


def verify_release(path):
    manifest_path = path / 'manifest.json'
    if manifest_path.is_symlink():
        raise ValueError('Reporting manifest must not be a symbolic link')
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    if manifest.get('schema_version') != 1 or not manifest.get('validation', {}).get('passed'):
        raise ValueError('Reporting release has not passed validation')
    required = {'warehouse.duckdb', 'report/report_controls.csv', 'report/reconciliation_metric.csv',
                'reporting-build.json', *(f'report/{name}.csv' for name in TABLES)}
    inventory = manifest.get('files', {})
    if not required <= inventory.keys():
        raise ValueError('Reporting release inventory is incomplete')
    observed = {p.relative_to(path).as_posix() for p in path.rglob('*') if p.is_file() and p != manifest_path}
    if observed != set(inventory):
        raise ValueError('Reporting release contains unlisted or missing artifacts')
    for name, recorded in inventory.items():
        relative = Path(name)
        file = path / relative
        if relative.is_absolute() or '..' in relative.parts or not file.resolve().is_relative_to(path.resolve()):
            raise ValueError('Reporting artifact escapes its release')
        if file.is_symlink() or not file.is_file() or file.stat().st_size != recorded['bytes'] or digest(file) != recorded['sha256']:
            raise ValueError(f'Reporting artifact changed: {name}')
    return manifest


def resolve_current(root):
    """Read the pointer once, verify it, and return a version to pin for all reads."""
    root = Path(root).resolve()
    pointer = json.loads((root / 'current.json').read_text(encoding='utf-8'))
    if pointer.get('schema_version') != 1:
        raise ValueError('Unknown reporting pointer schema')
    path = _version_path(root, pointer.get('release_id'))
    if digest(path / 'manifest.json') != pointer.get('manifest_sha256'):
        raise ValueError('Reporting manifest differs from committed pointer')
    manifest = verify_release(path)
    if manifest['release_id'] != pointer['release_id']:
        raise ValueError('Reporting release identity mismatch')
    return path


def _commit_pointer(root, release_id, previous_id):
    path = _version_path(root, release_id)
    # Validate everything before the only activation operation. Existing readers
    # continue using their old directory; versions are never deleted here.
    manifest = verify_release(path)
    if manifest.get('release_id') != release_id:
        raise ValueError('Reporting release identity mismatch')
    pointer = {'schema_version': 1, 'release_id': release_id, 'previous_release_id': previous_id,
               'manifest_sha256': digest(path / 'manifest.json'),
               'published_utc': datetime.now(timezone.utc).isoformat()}
    temporary = root / ('.current-' + uuid4().hex + '.tmp')
    try:
        write_json(temporary, pointer)
        os.replace(temporary, root / 'current.json')
    finally:
        temporary.unlink(missing_ok=True)
    return pointer


def activate_release(root, release_id):
    """Explicit rollback/activation of a previously validated immutable version."""
    root = Path(root).resolve()
    with writer_lock(root / 'current.json'):
        previous = resolve_current(root).name if (root / 'current.json').exists() else None
        return _commit_pointer(root, release_id, previous)


def _csv_rows_match(db, name, path):
    columns = db.execute(f'DESCRIBE analytics.{name}').fetchall()
    literal = '{' + ','.join("'" + r[0].replace("'", "''") + "':'" + r[1].replace("'", "''") + "'" for r in columns) + '}'
    reader = f'read_csv(?,header=true,auto_detect=false,columns={literal},allow_quoted_nulls=false)'
    for left, right in [(f'analytics.{name}', reader), (reader, f'analytics.{name}')]:
        mismatch = db.execute(f'SELECT * FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right}) LIMIT 1', [str(path)]).fetchone()
        if mismatch is not None:
            raise ValueError(f'Full-row CSV reconciliation failed: {name}')


def validate_candidate(source, warehouse, report):
    with closing(sqlite3.connect(source.resolve().as_uri() + '?mode=ro', uri=True)) as operational:
        expected = operational.execute('SELECT claims,incurred_cents,net_paid_cents,outstanding_cents FROM gold_finance').fetchone()
        dispositions = operational.execute('SELECT (SELECT count(*) FROM bronze),(SELECT count(*) FROM quarantine),financial_exceptions FROM gold_finance').fetchone()
        reference = operational.execute(
            'SELECT f.claim_id,f.revision,f.status,f.valuation_date,f.incurred_cents,'
            'd.customer_id,d.revision,d.state,p.policy_id,p.revision,p.product,b.net_paid_cents,b.outstanding_cents '
            'FROM fact_claim f JOIN dim_customer d USING(customer_key) JOIN dim_policy p USING(policy_key) '
            'JOIN claim_balances b USING(claim_id) ORDER BY f.claim_id').fetchall()
        trace_file = report / 'correction_trace.csv'
        if trace_file.exists():
            with trace_file.open(newline='', encoding='utf-8') as stream:
                traces = list(csv.DictReader(stream))
            if not traces or len({row['correction_id'] for row in traces}) != len(traces):
                raise ValueError('Correction trace must contain distinct source corrections')
            for row in traces:
                correction = operational.execute(
                    'SELECT c.proposed_by,c.reviewed_by,c.status,c.payload,b.digest,b.payload '
                    'FROM corrections c JOIN bronze b USING(raw_id) WHERE correction_id=? AND raw_id=?',
                    (int(row['correction_id']), int(row['raw_id']))).fetchone()
                if (correction is None or tuple(row[k] for k in ('proposed_by', 'reviewed_by', 'status')) != tuple(correction[:3])
                        or correction[2] != 'applied' or correction[0] == correction[1]
                        or row['original_digest'] != correction[4]
                        or row['claim_id'] != json.loads(correction[3])['claim_id']
                        or int(row['corrected_cents']) != json.loads(correction[3])['incurred_cents']
                        or int(row['original_cents']) != json.loads(correction[5])['incurred_cents']
                        or row['original_preserved'].lower() != 'true'):
                    raise ValueError('Correction trace does not match the approved source overlay')
                current = operational.execute('SELECT incurred_cents,raw_id FROM fact_claim WHERE claim_id=?', (row['claim_id'],)).fetchone()
                if current != (int(row['corrected_cents']), int(row['raw_id'])):
                    raise ValueError('Correction trace does not match the current published claim')
    with duckdb.connect(str(warehouse), read_only=True) as db:
        actual = db.execute('SELECT count(*),coalesce(sum(incurred_cents),0),coalesce(sum(net_paid_cents),0),'
                            'coalesce(sum(outstanding_cents),0) FROM analytics.mart_claim_balance').fetchone()
        if actual != expected:
            raise ValueError('Source-to-report financial controls do not reconcile')
        rows = db.execute(
            'SELECT f.claim_id,f.revision,f.status,f.valuation_date::VARCHAR,f.incurred_cents,'
            'c.customer_id,c.revision,c.state,p.policy_id,p.revision,p.product,b.net_paid_cents,b.outstanding_cents '
            'FROM analytics.fact_claim f JOIN analytics.dim_customer c USING(customer_key) '
            'JOIN analytics.dim_policy p USING(policy_key) JOIN analytics.mart_claim_balance b USING(claim_key) '
            'ORDER BY f.claim_id').fetchall()
        if rows != reference:
            raise ValueError('Full-row claim and temporal attribution reconciliation failed')
        for name in TABLES:
            _csv_rows_match(db, name, report / (name + '.csv'))
    with (report / 'report_controls.csv').open(newline='', encoding='utf-8') as stream:
        controls = list(csv.DictReader(stream))
    if len(controls) != 1 or tuple(int(controls[0][key]) for key in FINANCE) != expected:
        raise ValueError('Published report control CSV does not reconcile')
    if tuple(int(controls[0][key]) for key in ('bronze_records', 'quarantined_records', 'financial_exceptions')) != dispositions:
        raise ValueError('Published source disposition controls do not reconcile')
    history_file = report / 'assessment_snapshots.csv'
    if history_file.exists():
        with history_file.open(newline='', encoding='utf-8') as stream:
            history = list(csv.DictReader(stream))
        if not history or tuple(int(history[-1][key]) for key in FINANCE) != expected:
            raise ValueError('Latest assessment snapshot does not match the current source controls')
    return {'passed': True, 'source_to_report_controls': dict(zip(FINANCE, expected, strict=True)),
            'all_seven_csv_tables_exact': True, 'claim_attribution_columns': 13,
            'claim_attribution_rows': len(rows), 'scope': 'Independent operational/report comparison; not a production SLA'}


def publish_reporting(sqlite_path, publication_root, full_refresh=False, snapshots=None, correction_trace=None):
    """Build a complete private candidate, validate, then atomically activate it."""
    sqlite_path, root = Path(sqlite_path).resolve(), Path(publication_root).resolve()
    if not sqlite_path.is_file():
        raise ValueError('An existing operational database is required')
    longest = root / '.staging' / ('a' * 12) / 't/compiled/meridian_insurance/models/schema.yml' / ('accepted_values_dim_customer_' + 'a' * 32 + '.sql')
    if os.name == 'nt' and len(str(longest)) > 248:
        raise ValueError('Publication root is too deep for the Windows path budget; choose a shorter writable root')
    # Both guards are non-blocking; errors release all acquired guards. A source
    # guard spans snapshot, controls and activation, preventing stale publication.
    with writer_lock(root / 'current.json'), writer_lock(sqlite_path):
        previous = resolve_current(root) if (root / 'current.json').exists() else None
        release_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ') + '-' + uuid4().hex[:12]
        stage = root / '.staging' / uuid4().hex[:12]
        if (root / '.staging').is_symlink() or stage.resolve().parent.parent != root:
            raise ValueError('Reporting staging must remain within its release root')
        candidate = stage / 'candidate'
        report = candidate / 'report'
        report.mkdir(parents=True, exist_ok=False)
        snapshot = stage / 'source.sqlite'
        with closing(sqlite3.connect(sqlite_path.as_uri() + '?mode=ro', uri=True)) as original, closing(sqlite3.connect(snapshot)) as copied:
            original.backup(copied)
        warehouse = candidate / 'warehouse.duckdb'
        if previous is not None and not full_refresh:
            shutil.copy2(previous / 'warehouse.duckdb', warehouse)
        prepared = prepare(snapshot, warehouse)
        results = build(warehouse, full_refresh, stage / 't')
        exported = export(warehouse, report)
        export_controls(snapshot, report, snapshots)
        if correction_trace is not None:
            shutil.copy2(correction_trace, report / 'correction_trace.csv')
        validation = validate_candidate(snapshot, warehouse, report)
        receipt = {'prepared': prepared, 'exported': exported,
                   'dbt_results': [{'node': r['unique_id'], 'status': r['status']} for r in results['results']],
                   'optimisation': optimisation(snapshot), 'validation': validation,
                   'publication_mode': 'immutable version and atomic current pointer'}
        write_json(candidate / 'reporting-build.json', receipt)
        inventory = {p.relative_to(candidate).as_posix(): {'bytes': p.stat().st_size, 'sha256': digest(p)}
                     for p in sorted(candidate.rglob('*')) if p.is_file()}
        runtime_files = [ROOT / 'modernisation/coordination.py', ROOT / 'modernisation/pipeline.py',
                         ROOT / 'scripts/reporting.py', ROOT / 'scripts/publication.py', ROOT / 'requirements-lock.txt',
                         *(ROOT / 'modernisation/sql').glob('*.sql'),
                         ROOT / 'reporting/dbt_project.yml', ROOT / 'reporting/profiles.yml',
                         *(p for folder in ('models', 'tests') for p in (ROOT / 'reporting' / folder).rglob('*')
                           if p.is_file() and p.suffix in {'.sql', '.yml', '.yaml'})]
        manifest = {'schema_version': 1, 'release_id': release_id, 'validation': validation, 'files': inventory,
                    'source_snapshot_sha256': digest(snapshot),
                    'runtime_source_sha256': {p.relative_to(ROOT).as_posix(): digest(p) for p in runtime_files},
                    'runtime': {'python': sys.version.split()[0], 'duckdb': duckdb.__version__,
                                'dbt': results.get('metadata', {}).get('dbt_version')},
                    'previous_release_id': previous.name if previous else None,
                    'reader_contract': 'Resolve current once and pin its version for the complete refresh; legacy flat exports are unchanged.'}
        write_json(candidate / 'manifest.json', manifest)
        verify_release(candidate)
        versions = root / 'versions'
        versions.mkdir(exist_ok=True)
        destination = _version_path(root, release_id)
        candidate.rename(destination)
        # No success bookkeeping after activation: a process dying before this
        # call leaves the old pointer, and after it leaves a complete new version.
        pointer = _commit_pointer(root, release_id, previous.name if previous else None)
        return {'pointer': pointer, 'release_path': str(destination), 'report_data': str(destination / 'report'),
                'validation': validation, 'exported': exported}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, default=ROOT / 'data/control-centre/warehouse.sqlite')
    parser.add_argument('--publish-root', type=Path, required=True)
    parser.add_argument('--full-refresh', action='store_true')
    parser.add_argument('--snapshots-json', type=Path)
    parser.add_argument('--correction-trace', type=Path)
    parser.add_argument('--activate-release', help='Explicitly activate a retained validated version, including rollback')
    parser.add_argument('--resolve', action='store_true', help='Resolve and verify the current version without changing it')
    args = parser.parse_args()
    if args.activate_release and args.resolve:
        parser.error('--activate-release and --resolve are mutually exclusive')
    if args.resolve:
        result = {'release_path': str(resolve_current(args.publish_root))}
    elif args.activate_release:
        result = activate_release(args.publish_root, args.activate_release)
    else:
        result = publish_reporting(args.db, args.publish_root, args.full_refresh, args.snapshots_json, args.correction_trace)
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
