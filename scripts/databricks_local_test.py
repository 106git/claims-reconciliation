"""Exercise the managed-table adapter on OSS Delta. This is not cloud evidence."""
import argparse
import json
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


def main():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    from lakehouse import databricks_assessment
    from scripts.prepare_databricks import export
    parser = argparse.ArgumentParser()
    parser.add_argument('--warehouse', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if args.warehouse is None:
        candidates = sorted(Path('artifacts/assessments').glob('*/warehouse.duckdb'))
        if not candidates:
            parser.error('Run scripts.assessment first or supply --warehouse')
        args.warehouse = candidates[-1]
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        export(args.warehouse, root / 'handoff')
        builder = (SparkSession.builder.master('local[2]').appName('meridian-cloud-adapter-local-test')
                   .config('spark.sql.shuffle.partitions', '2')
                   .config('spark.sql.warehouse.dir', str(root / 'warehouse'))
                   .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
                   .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        try:
            params = SimpleNamespace(input=str(root / 'handoff/input.ndjson'),
                                     reference=str(root / 'handoff/reference.json'),
                                     manifest=str(root / 'handoff/manifest.json'),
                                     work_prefix='spark_catalog.default.meridian_local_work',
                                     backup_prefix='spark_catalog.default.meridian_local_backup',
                                     published_table='spark_catalog.default.meridian_local_published')
            proof = {'cloud_execution': False, 'scope': 'Local OSS Spark managed-table adapter integration'}
            # UC volume path validation is tested separately; these files are local fixtures.
            with patch.object(databricks_assessment, 'volume_file', Path):
                databricks_assessment.assess(spark, params, proof)
            proof['status'] = 'passed'
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(proof, default=str, indent=2))
            print(json.dumps(proof, default=str))
        finally:
            spark.stop()


if __name__ == '__main__':
    main()
