"""Reproducible local Spark assessment with Windows Java filesystem support.

Downloads only pinned Maven jars with SHA-256 checks. Uses an installed JDK 17+
or the project-local portable JDK; no system settings, ACLs or cloud resources change.
"""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen

import duckdb
import pyspark

ROOT = Path(__file__).resolve().parents[1]
MAVEN = 'https://repo.maven.apache.org/maven2/'
JARS = {
    'io/delta/delta-spark_2.13/4.0.0/delta-spark_2.13-4.0.0.jar':
        '538511702aae0ef6973a6a70af3d4543c9009f8edbed786a00737e2d3cd7f04e',
    'io/delta/delta-storage/4.0.0/delta-storage-4.0.0.jar':
        '9bdb9fb450f1e119eba53feb427f331b0d09072d26485b8273883ad72c9a2e1d',
    'org/antlr/antlr4-runtime/4.13.1/antlr4-runtime-4.13.1.jar':
        '54665d2838cc66458343468efc539e454fc95b46a8a04b13c6ac43fc9be63505',
    'com/globalmentor/hadoop-bare-naked-local-fs/0.1.0/hadoop-bare-naked-local-fs-0.1.0.jar':
        'e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62',
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--warehouse', type=Path, default=ROOT / 'data/reporting/warehouse.duckdb')
    parser.add_argument('--output-root', type=Path, default=ROOT / 'artifacts/spark')
    parser.add_argument('--evidence-dir', type=Path, default=ROOT / 'evidence')
    args = parser.parse_args()
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    run_root = args.output_root / stamp
    run_root.mkdir(parents=True, exist_ok=False)
    env = os.environ.copy()
    env['SPARK_LOCAL_IP'] = '127.0.0.1'
    local_jdks = list((ROOT / 'artifacts/tooling/jdk').glob('*/bin/javac.exe'))
    java_home = Path(env['JAVA_HOME']) if env.get('JAVA_HOME') else (
        local_jdks[0].parents[1] if local_jdks else None)
    if java_home:
        env['JAVA_HOME'] = str(java_home)
        env['PATH'] = str(java_home / 'bin') + os.pathsep + env['PATH']
    if not shutil.which('java', path=env.get('PATH')):
        raise RuntimeError('JDK 17+ required: set JAVA_HOME or install a project-local portable JDK')
    dependencies = []
    if os.name == 'nt':
        tools = ROOT / 'artifacts/tooling/spark-jars'
        tools.mkdir(parents=True, exist_ok=True)
        for coordinate, expected in JARS.items():
            target = tools / coordinate.rsplit('/', 1)[1]
            if not target.exists():
                with urlopen(MAVEN + coordinate, timeout=60) as response:
                    content = response.read()
                if hashlib.sha256(content).hexdigest() != expected:
                    raise RuntimeError(f'Download digest mismatch: {target.name}')
                target.write_bytes(content)
            if hashlib.sha256(target.read_bytes()).hexdigest() != expected:
                raise RuntimeError(f'Cached digest mismatch: {target.name}')
            dependencies.append({'artifact': target.name, 'sha256': expected, 'url': MAVEN + coordinate})
        java_bin = Path(shutil.which('javac', path=env['PATH']) or '')
        if not java_bin.is_file():
            raise RuntimeError('A full JDK with javac is required on Windows')
        classes = run_root / 'classes'
        classes.mkdir()
        spark_jars = str(Path(pyspark.__file__).parent / 'jars' / '*')
        classpath = spark_jars + os.pathsep + str(tools / 'hadoop-bare-naked-local-fs-0.1.0.jar')
        subprocess.run([str(java_bin), '-cp', classpath, '-d', str(classes),
                        str(ROOT / 'lakehouse/java/MeridianLocalFs.java')], env=env, check=True)
        adapter = run_root / 'meridian-local-fs.jar'
        subprocess.run([str(java_bin.with_name('jar.exe')), '--create', '--file', str(adapter),
                        '-C', str(classes), '.'], env=env, check=True)
        env['SPARK_DIST_CLASSPATH'] = os.pathsep.join([*(str(p) for p in sorted(tools.glob('*.jar'))), str(adapter)])
        env['MERIDIAN_LOCAL_SPARK_JARS'] = '1'
    with duckdb.connect(str(args.warehouse), read_only=True) as db:
        db.execute('BEGIN')
        columns = ['raw_id', 'source', 'effective_payload', 'accepted', 'digest']
        rows = db.execute('select ' + ','.join(columns) + ' from raw.bronze order by raw_id').fetchall()
        claims = db.execute('SELECT f.claim_id,f.revision,f.status,f.raw_id,p.policy_id,'
                            'f.valuation_date AS effective_at,f.incurred_cents FROM analytics.fact_claim f '
                            'JOIN analytics.dim_policy p ON f.policy_key=p.policy_key').fetch_arrow_table().to_pylist()
        db.execute('COMMIT')
    canonical = sorted(json.dumps(r, sort_keys=True, default=str, separators=(',', ':')) for r in claims)
    expected = {'claims': len(claims), 'incurred_cents': sum(r['incurred_cents'] for r in claims),
                'bronze_rows': len(rows), 'claim_rows_sha256': hashlib.sha256('\n'.join(canonical).encode()).hexdigest()}
    input_path, reference, result_path = (run_root / name for name in ('input.ndjson', 'reference.json', 'result.json'))
    input_path.write_text('\n'.join(json.dumps(dict(zip(columns, row, strict=True))) for row in rows), encoding='utf-8')
    reference.write_text(json.dumps(expected, indent=2))
    command = [sys.executable, str(ROOT / 'lakehouse/claims_job.py'), '--local', '--input', str(input_path),
               '--output', str(run_root / 'delta'), '--evidence', str(result_path), '--expected-json', str(reference)]
    with (run_root / 'spark.log').open('w', encoding='utf-8') as log:
        completed = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=600)
    if completed.returncode:
        raise RuntimeError(f'Spark assessment failed with exit {completed.returncode}; inspect {run_root / "spark.log"}')
    result = json.loads(result_path.read_text())
    result['runtime'] = {'platform': sys.platform, 'filesystem': 'Java local adapter + Delta LocalLogStore'
                         if os.name == 'nt' else 'standard Hadoop local filesystem',
                         'pinned_maven_dependencies': dependencies, 'cloud_execution': False}
    temporary = args.evidence_dir / 'spark-job.tmp'
    temporary.write_text(json.dumps(result, indent=2))
    temporary.replace(args.evidence_dir / 'spark-job.json')
    (args.evidence_dir / 'spark-success.log').write_text((run_root / 'spark.log').read_text(encoding='utf-8'))
    (args.evidence_dir / 'spark-execution-status.json').write_text(json.dumps(
        {'attempted': True, 'passed': True, 'utc': result['utc'], 'platform': sys.platform,
         'blocker_resolved': True, 'independent_warehouse_reconciliation': True,
         'databricks_deployed': False, 'ubuntu_ci_execution': 'pending'}, indent=2))
    print(json.dumps({'verified': result['verification'], 'expected': expected,
                      'elapsed_seconds': result['elapsed_seconds'], 'run_directory': str(run_root)}, indent=2))


if __name__ == '__main__':
    main()
