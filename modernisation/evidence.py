"""Read-only, allowlisted local assessment artifacts for the control centre."""
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ARTIFACTS = {
    'assessment': 'assessment-latest.json',
    'ingestion': 'ingestion-recovery.json',
    'correction': 'source-correction.json',
    'powerbi': 'powerbi-assessment-verification.json',
    'spark': 'spark-job.json',
    'migration': 'lakehouse-assessment.json',
    'access': 'access-assessment.json',
    'validation': 'extended-validation.json',
    'reporting': 'reporting-build.json',
    'incremental': 'dbt-incremental-verification.json',
    'infrastructure': 'bicep-validation.json',
}
DEFAULT_ROOT = Path(__file__).resolve().parents[1] / 'evidence'


def catalog(root: Path) -> dict[str, Any]:
    artifacts: dict[str, Any] = {}
    for key, name in ARTIFACTS.items():
        path = root / name
        record: dict[str, Any] = {'artifact': name, 'status': 'missing'}
        try:
            # Do not expose arbitrary paths, symlink targets, raw logs or credentials.
            if path.is_symlink():
                raise ValueError('Symlink artifacts are not served')
            if path.stat().st_size > 2_000_000:
                raise ValueError('Artifact exceeds display limit')
            content = path.read_bytes()
            data = json.loads(content)
            if not isinstance(data, dict):
                raise ValueError('Expected a JSON object')
            data.pop('run_directory', None)
            record.update(status='available', sha256=hashlib.sha256(content).hexdigest(),
                          modified_utc=datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(),
                          data=data)
        except FileNotFoundError:
            pass
        except (OSError, ValueError):
            record['status'] = 'unavailable'
        artifacts[key] = record
    return {'scope': 'Recorded local synthetic assessment results; not live cloud monitoring',
            'artifacts': artifacts}


SOURCES = {
    'sources': 'modernisation/synthetic.py',
    'ingestion': 'modernisation/pipeline.py',
    'warehouse': 'modernisation/sql/gold.sql',
    'dbt': 'reporting/models/marts/fact_claim.sql',
    'history': 'reporting/models/marts/dim_customer.sql',
    'spark': 'lakehouse/claims_job.py',
    'report': 'powerbi/assessment/measures.dax',
    'access': 'scripts/access_assessment.py',
    'recovery': 'scripts/lakehouse_assessment.py',
    'ci': '.github/workflows/lakehouse.yml',
    'cloud': 'infra/main.bicep',
}


def sources(root: Path | None = None) -> dict[str, Any]:
    """Expose only reviewed project sources; never accept a caller-supplied path."""
    project = (root or DEFAULT_ROOT.parent).resolve()
    result: dict[str, Any] = {}
    for key, name in SOURCES.items():
        path = project / name
        record: dict[str, Any] = {'path': name, 'status': 'unavailable'}
        try:
            if path.is_symlink() or not path.resolve().is_relative_to(project):
                raise ValueError('Source escapes project')
            content = path.read_bytes()
            if len(content) > 200_000:
                raise ValueError('Source exceeds display limit')
            record.update(status='available', text=content.decode('utf-8'),
                          sha256=hashlib.sha256(content).hexdigest())
        except (OSError, ValueError):
            pass
        result[key] = record
    return result
