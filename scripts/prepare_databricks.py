"""Export an immutable synthetic handoff from the existing warehouse, read-only."""
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path


def export(warehouse, output):
    import duckdb
    output.mkdir(parents=True, exist_ok=False)
    with duckdb.connect(str(warehouse), read_only=True) as db:
        db.execute('BEGIN')
        fields = ['raw_id', 'source', 'effective_payload', 'accepted', 'digest']
        bronze = db.execute('SELECT ' + ','.join(fields) + ' FROM raw.bronze ORDER BY raw_id').fetchall()
        claims = db.execute('SELECT f.claim_id,f.revision,f.status,f.raw_id,p.policy_id,'
                            'f.valuation_date AS effective_at,f.incurred_cents FROM analytics.fact_claim f '
                            'JOIN analytics.dim_policy p ON f.policy_key=p.policy_key').fetch_arrow_table().to_pylist()
        db.execute('COMMIT')
    canonical = sorted(json.dumps(row, sort_keys=True, default=str, separators=(',', ':')) for row in claims)
    expected = {'claims': len(claims), 'incurred_cents': sum(row['incurred_cents'] for row in claims),
                'bronze_rows': len(bronze),
                'claim_rows_sha256': hashlib.sha256('\n'.join(canonical).encode()).hexdigest()}
    (output / 'input.ndjson').write_text('\n'.join(json.dumps(dict(zip(fields, row, strict=True)))
                                                for row in bronze), encoding='utf-8')
    (output / 'reference.json').write_text(json.dumps(expected, indent=2), encoding='utf-8')
    inventory = {name: {'bytes': (output / name).stat().st_size,
                        'sha256': hashlib.sha256((output / name).read_bytes()).hexdigest()}
                 for name in ('input.ndjson', 'reference.json')}
    manifest = {'created_utc': datetime.now(timezone.utc).isoformat(), 'synthetic_only': True,
                'reference_origin': 'Independent dbt warehouse SQL, not recomputed from the Spark output',
                'files': inventory, 'controls': expected}
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    return manifest


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--warehouse', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    print(json.dumps(export(args.warehouse, args.output), indent=2))
