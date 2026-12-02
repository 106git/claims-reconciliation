"""Offline candidate checks. Unsupported SQL nodes are reported, never called validated."""
import ast
import json
from pathlib import Path

import sqlglot
from sqlglot import exp

ROOT = Path(__file__).resolve().parents[1]
results = {}
for path in (ROOT / 'snowflake').glob('*.sql'):
    statements = [node for node in sqlglot.parse(path.read_text(), read='snowflake') if node is not None]
    results[path.name] = {'statements': len(statements),
                          'structured_parse': sum(not isinstance(n, exp.Command) for n in statements),
                          'unsupported_command_nodes': sum(isinstance(n, exp.Command) for n in statements)}
ast.parse((ROOT / 'lakehouse/claims_job.py').read_text())
proof = {'snowflake': results, 'spark_python_syntax': 'passed',
         'limitations': 'Offline syntax only. Command nodes are opaque; neither Snowflake execution nor Databricks deployment verified.'}
(ROOT / 'evidence').mkdir(parents=True, exist_ok=True)
(ROOT / 'evidence/candidate-validation.json').write_text(json.dumps(proof, indent=2))
print(json.dumps(proof, indent=2))
