"""Export the existing synthetic raw handoff for the independent Spark job."""
import json
from pathlib import Path

import duckdb

root = Path(__file__).resolve().parents[1]
target = root / 'artifacts/spark-input.ndjson'
with duckdb.connect(str(root / 'data/reporting/warehouse.duckdb'), read_only=True) as db:
    columns = ['raw_id', 'source', 'effective_payload', 'accepted', 'digest']
    rows = db.execute('select ' + ','.join(columns) + ' from raw.bronze order by raw_id').fetchall()
target.write_text('\n'.join(json.dumps(dict(zip(columns, row, strict=True))) for row in rows), encoding='utf-8')
print(f'{len(rows)} synthetic Bronze envelopes exported to {target}')
