"""Manual synthetic assessment. No grants, cloud provisioning, or schedules.

Run as distinct approved pipeline/reporting principals. Output identifiers and
volume paths are supplied only after review. Every run uses fresh table names.
"""
import argparse
import hashlib
import io
import json
import re
from datetime import datetime, timezone
from pathlib import Path

try:
    from lakehouse.uc_storage import DeltaStorage, identifier
except ModuleNotFoundError:
    from uc_storage import DeltaStorage, identifier


def source_hashes():
    # Databricks compiles and execs Python tasks without defining __file__.
    root = Path(source_hashes.__code__.co_filename).resolve().parent
    return {name: hashlib.sha256((root / name).read_bytes()).hexdigest()
            for name in ('databricks_assessment.py', 'claims_job.py', 'uc_storage.py')}


def volume_bytes(path, client=None):
    if client is None:
        return path.read_bytes()
    return client.files.download(str(path)).contents.read()


def write_evidence(path, proof, client=None):
    if client is None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('x', encoding='utf-8') as stream:
            json.dump(proof, stream, default=str, indent=2)
    else:
        client.files.create_directory(str(path.parent))
        payload = json.dumps(proof, default=str, indent=2).encode('utf-8')
        client.files.upload(str(path), io.BytesIO(payload), overwrite=False)


def volume_file(value):
    path = Path(value)
    if not str(path).startswith('/Volumes/') or '..' in path.parts or len(path.parts) < 7:
        raise ValueError('Use an isolated file beneath /Volumes/catalog/schema/volume/run_id/')
    return path


def reconcile(expected, actual):
    for key in ('claims', 'incurred_cents', 'bronze_rows', 'claim_rows_sha256'):
        if actual[key] != expected[key]:
            raise ValueError(f'Independent warehouse mismatch: {key}')


def equal_rows(left, right):
    if set(left.columns) != set(right.columns):
        raise ValueError('Backup/restore schema mismatch')
    right = right.select(left.columns)
    if left.exceptAll(right).limit(1).count() or right.exceptAll(left).limit(1).count():
        raise ValueError('Backup/restore full-row mismatch')


def denied(operation):
    try:
        operation()
    except Exception as error:
        # Missing resources, stopped compute and connectivity errors are not denials.
        getter = getattr(error, 'getCondition', None) or getattr(error, 'getErrorClass', None)
        code = str(getter() if getter else '')
        known = ('INSUFFICIENT_PERMISSIONS', 'PERMISSION_DENIED', 'UNAUTHORIZED_ACCESS')
        if not any(x in code for x in known):
            # Some UC write denials arrive as Py4J Java exceptions, without a
            # Python error-class getter. Match the exact typed Java exception;
            # missing resources and arbitrary messages remain failures.
            java = getattr(error, 'java_exception', None)
            if java is None or java.getClass().getName() != (
                    'com.databricks.sql.managedcatalog.acl.UnauthorizedAccessException'):
                raise
            code = 'PERMISSION_DENIED'
        return {'observed': 'denied', 'error_class': code}
    raise PermissionError('Expected denial succeeded; permissions are broader than approved')


def assess(spark, args, proof):
    try:
        from lakehouse.claims_job import run
    except ModuleNotFoundError:
        from claims_job import run
    source = volume_file(args.input)
    reference = volume_file(args.reference)
    client = getattr(args, 'volume_client', None)
    manifest = json.loads(volume_bytes(volume_file(args.manifest), client))
    for key, path in (('input.ndjson', source), ('reference.json', reference)):
        if hashlib.sha256(volume_bytes(path, client)).hexdigest() != manifest['files'][key]['sha256']:
            raise ValueError(f'Input provenance changed: {key}')
    expected = json.loads(volume_bytes(reference, client))
    work = DeltaStorage(spark, identifier(args.work_prefix), managed=True)
    backup = DeltaStorage(spark, identifier(args.backup_prefix), managed=True)
    published = identifier(args.published_table)
    names = [work.name('bronze'), work.name('current_claims'), work.name('restored'),
             backup.name('claims'), published]
    if len(set(names)) != len(names):
        raise ValueError('Assessment, backup, restore and publication must be separate tables')
    if any(spark.catalog.tableExists(name) for name in names):
        raise ValueError('Fresh run required; existing tables will never be overwritten')
    first = run(spark, str(source), work.root, managed=True)
    replay = run(spark, str(source), work.root, managed=True)
    reconcile(expected, first)
    reconcile(expected, replay)
    current = work.read(work.name('current_claims'))
    # A new physical Delta write, not a shallow clone or transaction-version restore.
    backup.save(current, backup.name('claims'))
    equal_rows(current, backup.read(backup.name('claims')))
    restored = work.name('restored')
    work.save(backup.read(backup.name('claims')), restored)
    # Deliberately corrupt only this new scratch restore, never the source or report.
    victim = current.select('claim_key').orderBy('claim_key').first()['claim_key']
    work.delta(restored).delete("claim_key = '" + victim + "'")
    try:
        equal_rows(current, work.read(restored))
    except ValueError:
        proof['corruption_detected'] = True
    else:
        raise ValueError('Missing-row injection was not detected')
    # Restore to a second fresh table so failed data is retained for inspection.
    recovered = work.name('recovered')
    if spark.catalog.tableExists(recovered):
        raise ValueError('Recovery destination already exists')
    work.save(backup.read(backup.name('claims')), recovered)
    equal_rows(current, work.read(recovered))
    work.save(work.read(recovered), published)
    equal_rows(current, spark.table(published))
    proof.update(first_run=first, idempotent_replay=replay, independent_reference=expected,
                 backup_table=backup.name('claims'), corrupted_scratch=restored,
                 restored_table=recovered, published_table=published,
                 full_row_backup_restore=True, tables=names + [recovered])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=['assess', 'reporting-probe', 'failure-probe'], required=True)
    parser.add_argument('--expected-principal', required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--input')
    parser.add_argument('--reference')
    parser.add_argument('--manifest')
    parser.add_argument('--work-prefix', required=True)
    parser.add_argument('--backup-prefix', required=True)
    parser.add_argument('--published-table', required=True)
    parser.add_argument('--evidence', required=True)
    parser.add_argument('--volume-io', choices=['posix', 'sdk'], default='posix')
    args = parser.parse_args()
    if not re.fullmatch(r'meridian_[a-z0-9_]{1,48}', args.run_id):
        parser.error('run-id must be meridian_ followed by 1–48 lowercase identifier characters')
    for name in (args.work_prefix, args.backup_prefix, args.published_table):
        identifier(name)
        if not name.rsplit('.', 1)[1].startswith(args.run_id + '_'):
            parser.error('Every table prefix/name must be scoped to this run-id')
    output = volume_file(args.evidence)
    if args.run_id not in output.parts or (args.volume_io == 'posix' and output.exists()):
        parser.error('Evidence must be a new file in the run-id directory')
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    actual = spark.sql('SELECT current_user() AS principal').first()['principal']
    runtime = {'spark_version': spark.version}
    for label in ('clusterId', 'jobId', 'jobRunId'):
        runtime[label] = spark.conf.get('spark.databricks.clusterUsageTags.' + label, 'unavailable')
    code_hashes = source_hashes()
    proof = {'runtime': runtime, 'code_sha256': code_hashes, 'run_id': args.run_id, 'mode': args.mode, 'principal': actual,
             'started_utc': datetime.now(timezone.utc).isoformat(), 'status': 'running',
             'scope': 'Synthetic assessment; cloud execution only if run in approved Databricks workspace'}
    args.volume_client = None
    try:
        if actual != args.expected_principal:
            raise PermissionError('Actual run-as identity differs from approved identity')
        proof['volume_io'] = args.volume_io
        if args.volume_io == 'sdk':
            from databricks.sdk import WorkspaceClient
            args.volume_client = WorkspaceClient(auth_type='runtime')
            api_principal = args.volume_client.current_user.me().user_name
            proof['files_api_principal'] = api_principal
            if api_principal != actual:
                raise PermissionError('Files API identity differs from the Spark run-as identity')
        if args.mode == 'assess':
            assess(spark, args, proof)
        elif args.mode == 'reporting-probe':
            proof['published_read'] = spark.table(args.published_table).count()
            if proof['published_read'] <= 0:
                raise ValueError('Published table is empty')
            proof['raw_read'] = denied(lambda: spark.table(args.work_prefix + '_bronze').limit(1).collect())
            proof['backup_read'] = denied(lambda: spark.table(args.backup_prefix + '_claims').limit(1).collect())
            proof['published_write'] = denied(lambda: spark.sql(
                f'INSERT INTO {args.published_table} SELECT * FROM {args.published_table} WHERE 1=0').collect())
        else:
            # Deliberately failed run invokes native Jobs failure notification.
            # Delivery/receipt must be recorded independently by the operator.
            proof['controlled_failure'] = True
            raise ValueError('MERIDIAN_MONITORING_PROBE: deliberate reconciliation failure')
        proof['status'] = 'passed'
    except Exception as error:
        proof.update(status='failed', error_type=type(error).__name__, error=str(error)[:2000])
        raise
    finally:
        proof['finished_utc'] = datetime.now(timezone.utc).isoformat()
        # Preserve the original failure in stdout even when evidence storage fails.
        print(json.dumps(proof, default=str))
        try:
            write_evidence(output, proof, args.volume_client)
        except Exception as persistence_error:
            print(json.dumps({'evidence_write_error': str(persistence_error)[:2000]}))
            if proof['status'] != 'failed':
                raise


if __name__ == '__main__':
    main()
