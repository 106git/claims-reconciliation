"""Run the isolated T-SQL port, comparing business rows with the independent dbt warehouse."""
import argparse
import hashlib
import json
import subprocess
from datetime import date, datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
TABLES = ['dim_customer', 'dim_policy', 'dim_date', 'dim_claim', 'fact_claim', 'fact_payment', 'mart_claim_balance']


def canonical(rows):
    def clean(value):
        if isinstance(value, (date, datetime)):
            return value.isoformat()[:10]
        return value
    return sorted(json.dumps([clean(v) for v in row], ensure_ascii=False, separators=(',', ':')) for row in rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--warehouse', type=Path, default=ROOT / 'data/reporting/warehouse.duckdb')
    parser.add_argument('--controls', type=Path, default=ROOT / 'powerbi/data/report_controls.csv')
    parser.add_argument('--server', default=r'(localdb)\MeridianAssessment')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--allow-local-script', action='store_true',
                        help='Approved process-only RemoteSigned policy for the reviewed local SQL test script')
    args = parser.parse_args()
    output = args.output or ROOT / 'artifacts/sqlserver' / datetime.now().strftime('%Y%m%d_%H%M%S')
    output.mkdir(parents=True, exist_ok=False)
    import csv
    with args.controls.open(encoding='utf-8-sig', newline='') as stream:
        controls = list(csv.DictReader(stream))
    if len(controls) != 1:
        raise ValueError('Expected exactly one independent operational control record')
    payload = {'controls': {k: int(controls[0][k]) for k in ['claims', 'incurred_cents', 'net_paid_cents']}}
    with duckdb.connect(str(args.warehouse), read_only=True) as db:
        columns = [c[0] for c in db.execute('SELECT * FROM raw.bronze LIMIT 0').description]
        payload['bronze'] = [dict(zip(columns, row)) for row in db.execute('SELECT * FROM raw.bronze ORDER BY raw_id').fetchall()]
        (output / 'input.json').write_text(json.dumps(payload), encoding='utf-8')
        policy = ['-ExecutionPolicy', 'RemoteSigned'] if args.allow_local_script else []
        process = subprocess.run(['powershell.exe', '-NoProfile', *policy, '-File', str(ROOT / 'sqlserver/run.ps1'),
                                  '-InputJson', str((output / 'input.json').resolve()), '-OutputDirectory',
                                  str(output.resolve()), '-Server', args.server], capture_output=True, text=True, timeout=300)
        (output / 'runner.log').write_text(process.stdout + process.stderr, encoding='utf-8')
        if process.returncode:
            raise RuntimeError(f'SQL Server execution failed; inspect {output / "runner.log"}')
        comparisons = {}
        for name in TABLES:
            with (output / f'{name}.csv').open(encoding='utf-8-sig', newline='') as stream:
                reader = csv.DictReader(stream)
                cols = reader.fieldnames
                if not cols or any(not c.replace('_', '').isalnum() for c in cols):
                    raise ValueError('Unexpected SQL export columns')
            with (output / f'{name}.ndjson').open(encoding='utf-8-sig') as stream:
                typed_rows = [json.loads(line) for line in stream if line.strip()]
            if any(set(row) != set(cols) for row in typed_rows):
                raise ValueError(f'SQL export columns changed: {name}')
            actual = canonical([[row[c] for c in cols] for row in typed_rows])
            expected = canonical(db.execute('SELECT ' + ','.join(f'"{c}"' for c in cols) + ' FROM analytics.' + name).fetchall())
            if actual != expected:
                raise ValueError(f'Exact business-row comparison failed: {name}')
            comparisons[name] = {'rows': len(actual), 'sha256': hashlib.sha256('\n'.join(actual).encode()).hexdigest()}
        result = json.loads((output / 'execution.json').read_text(encoding='utf-8-sig'))
        result['independent_dbt_business_rows'] = comparisons
        result['scope'] += '; full-snapshot T-SQL port, not incremental dbt-on-SQL-Server'
        (ROOT / 'evidence/sqlserver-assessment.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
        print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
