"""Publish a hash-verified historical assessment snapshot for explicit Desktop refresh.

Refresh Power BI only after this command finishes. Publication is file-by-file,
with the manifest last, not an atomic multi-file transaction.
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def publish(folder, stage):
    manifest = json.loads((folder / 'assessment.json').read_text())
    if manifest['status'] != 'passed':
        raise ValueError('Only a passed assessment can be published')
    source = folder / ('before-report' if stage == 'before' else 'after-report')
    paths = sorted(source.glob('*.csv')) + [source / 'export-manifest.json']
    for path in paths:
        recorded = manifest['inventory'][path.relative_to(folder).as_posix()]['sha256']
        if hashlib.sha256(path.read_bytes()).hexdigest() != recorded:
            raise ValueError(f'Assessment artifact changed: {path.name}')
    expected = json.loads((source / 'export-manifest.json').read_text())
    with (source / 'fact_claim.csv').open(newline='', encoding='utf-8') as stream:
        claims = list(csv.DictReader(stream))
    assert len(claims) == expected['claims']
    assert sum(int(row['incurred_cents']) for row in claims) == expected['incurred_cents']
    target = ROOT / 'powerbi/data'
    target.mkdir(parents=True, exist_ok=True)
    for path in paths:
        temporary = target / (path.name + '.tmp')
        temporary.write_bytes(path.read_bytes())
        temporary.replace(target / path.name)
    (target / '_assessment-snapshot.json').write_text(json.dumps(
        {'run_id': manifest['run_id'], 'stage': stage, 'expected': expected}, indent=2))
    print(f'Published {stage} snapshot: {expected["claims"]} claims, {expected["incurred_cents"]} cents. Refresh Desktop now.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-dir', required=True, type=Path)
    parser.add_argument('--stage', choices=['before', 'after'], required=True)
    args = parser.parse_args()
    publish(args.run_dir, args.stage)


if __name__ == '__main__':
    main()
