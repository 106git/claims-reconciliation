"""PySpark/Delta job, runnable locally or as a Databricks Python task.

Input is the versioned validated Bronze handoff from scripts.reporting, not real data.
No cloud credentials or storage paths are hard-coded. Run against a fresh output root.
"""

import argparse
import hashlib
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

try:
    from lakehouse.uc_storage import DeltaStorage
except ModuleNotFoundError:
    from uc_storage import DeltaStorage


def run(spark, input_path, output_path, managed=False):
    storage = DeltaStorage(spark, output_path, managed)
    bronze_schema = 'raw_id long, source string, effective_payload string, accepted boolean, digest string'
    raw = spark.read.schema(bronze_schema).json(input_path)
    if raw.filter('raw_id IS NULL OR source IS NULL OR digest IS NULL').limit(1).count():
        raise ValueError('Invalid Bronze envelope; publication refused')
    if raw.groupBy('raw_id').count().filter('count > 1').limit(1).count():
        raise ValueError('Duplicate raw_id in handoff; publication refused')
    bronze_path = storage.name('bronze')
    if storage.exists(bronze_path):
        (storage.delta(bronze_path).alias('t').merge(raw.alias('s'), 't.raw_id=s.raw_id')
         .whenNotMatchedInsertAll().execute())
        # A Bronze ID may never silently change its original envelope/hash.
        if (storage.read(bronze_path).alias('t').join(raw.alias('s'), 'raw_id')
                .filter('t.digest <> s.digest OR t.effective_payload <> s.effective_payload').limit(1).count()):
            raise ValueError('Changed Bronze snapshot requires a new isolated output version')
    else:
        storage.save(raw, bronze_path)
    schema = ('claim_id string, policy_id string, revision long, effective_at date, '
              'status string, incurred_cents long')
    parsed = (raw.filter("source='claims' AND accepted=true")
              .withColumn('p', F.from_json('effective_payload', schema))
              .select('raw_id', 'digest', 'p.*'))
    if parsed.filter('claim_id IS NULL OR revision IS NULL OR incurred_cents IS NULL '
                     'OR incurred_cents < 0 OR effective_at IS NULL').limit(1).count():
        raise ValueError('Claims contract violation; Silver publication refused')
    latest = (parsed.withColumn('rank', F.row_number().over(Window.partitionBy('claim_id')
              .orderBy(F.desc('revision'), F.desc('raw_id')))).filter('rank=1').drop('rank')
              .withColumn('claim_key', F.sha2('claim_id', 256)))
    target_path = storage.name('current_claims')
    if storage.exists(target_path):
        (storage.delta(target_path).alias('t').merge(latest.alias('s'), 't.claim_key=s.claim_key')
         .whenMatchedUpdateAll(condition='t.digest <> s.digest')
         .whenNotMatchedInsertAll().execute())
    else:
        storage.save(latest, target_path)
    target = storage.read(target_path)
    # Bidirectional EXCEPT ALL detects wrong rows, duplicates and unexpected leftovers.
    if latest.exceptAll(target.select(latest.columns)).limit(1).count() or target.select(
            latest.columns).exceptAll(latest).limit(1).count():
        raise ValueError('Source-to-Delta row reconciliation failed')
    row = target.agg(F.count('*').alias('claims'), F.sum('incurred_cents').alias('incurred_cents')).first()
    # Driver-side digest is deliberately bounded to this small assessment fixture.
    columns = ['claim_id', 'revision', 'status', 'raw_id', 'policy_id', 'effective_at', 'incurred_cents']
    canonical = sorted(json.dumps(r.asDict(), sort_keys=True, default=str, separators=(',', ':'))
                       for r in target.select(columns).collect())
    return {'claims': row['claims'], 'incurred_cents': row['incurred_cents'],
            'claim_rows_sha256': hashlib.sha256('\n'.join(canonical).encode()).hexdigest(),
            'bronze_rows': raw.count(), 'row_reconciliation': 'passed',
            'delta_history': [r.asDict() for r in storage.delta(target_path).history(5).collect()]}


def main():
    started = time.perf_counter()
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--local', action='store_true', help='Configure OSS Spark/Delta; omit on Databricks')
    parser.add_argument('--evidence', type=Path)
    parser.add_argument('--expected-json', type=Path, help='Independent frozen warehouse reconciliation controls')
    args = parser.parse_args()
    builder = SparkSession.builder.appName('meridian-claims-migration')
    if args.local:
        from delta import configure_spark_with_delta_pip
        builder = (builder.master('local[2]').config('spark.sql.shuffle.partitions', '2')
                   .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
                   .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
        if os.name == 'nt' and os.environ.get('MERIDIAN_LOCAL_SPARK_JARS'):
            # The local runner loads reviewed jars on the JVM classpath. Spark's
            # distributed jar fetch calls winutils even in local mode on Windows.
            # BareLocalFileSystem uses Java file APIs; Windows ACLs still apply.
            builder = builder.config('spark.hadoop.fs.file.impl',
                                     'com.globalmentor.apache.hadoop.fs.BareLocalFileSystem').config(
                                         'spark.hadoop.fs.AbstractFileSystem.file.impl',
                                         'org.meridian.spark.MeridianLocalFs').config(
                                             'spark.delta.logStore.file.impl', 'io.delta.storage.LocalLogStore')
            spark = builder.getOrCreate()
        else:
            spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        spark = builder.getOrCreate()
    try:
        first = run(spark, args.input, args.output)
        second = run(spark, args.input, args.output)
        assert (first['claims'], first['incurred_cents']) == (second['claims'], second['incurred_cents'])
        assert first['claim_rows_sha256'] == second['claim_rows_sha256'], 'Replay changed claim rows'
        expected = json.loads(args.expected_json.read_text()) if args.expected_json else None
        if expected:
            for name in ('claims', 'incurred_cents', 'bronze_rows', 'claim_rows_sha256'):
                if first[name] != expected[name] or second[name] != expected[name]:
                    raise ValueError(f'Independent warehouse reconciliation failed: {name}')
        result = {'first_run': first, 'idempotent_replay': second,
                  'engine': spark.version, 'execution': 'local OSS Spark' if args.local else 'Databricks task',
                  'utc': datetime.now(timezone.utc).isoformat(), 'elapsed_seconds': time.perf_counter() - started,
                  'independent_reference': expected,
                  'verification': {'passed': True, 'exact_rows': True, 'idempotent_replay': True,
                                   'independent_warehouse': expected is not None}}
        if args.evidence:
            args.evidence.write_text(json.dumps(result, default=str, indent=2))
        print(json.dumps(result, default=str, indent=2))
    finally:
        if args.local:
            spark.stop()


if __name__ == '__main__':
    main()
