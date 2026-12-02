"""Record local validation commands and outcomes; this is not a GitHub Actions run."""
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
steps = [('lint', ['-m', 'ruff', 'check', '.']),
         ('types', ['-m', 'mypy', 'modernisation']),
         ('python_tests', ['-m', 'unittest', 'discover', '-s', 'tests', '-v']),
         ('candidate_syntax', ['-m', 'scripts.verify_candidates']),
         ('access_matrix', ['-m', 'scripts.access_assessment']),
         ('delta_migration_restore', ['-m', 'scripts.lakehouse_assessment'])]
results = []
for name, args in steps:
    start = time.perf_counter()
    completed = subprocess.run([sys.executable, *args], cwd=ROOT, text=True, capture_output=True)
    (ROOT / 'evidence' / f'extended-{name}.txt').write_text(completed.stdout + completed.stderr, encoding='utf-8')
    results.append({'step': name, 'return_code': completed.returncode, 'seconds': time.perf_counter() - start,
                    'command': ['python', *args]})
    print(name, completed.returncode, flush=True)
    if completed.returncode:
        break
report = {'execution': 'local subprocess validation, NOT hosted CI/CD',
          'utc': datetime.now(timezone.utc).isoformat(), 'steps': results,
          'all_passed': len(results) == len(steps) and all(r['return_code'] == 0 for r in results)}
(ROOT / 'evidence/extended-validation.json').write_text(json.dumps(report, indent=2))
raise SystemExit(0 if report['all_passed'] else 1)
