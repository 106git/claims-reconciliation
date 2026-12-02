import hashlib
from pathlib import Path
import unittest
from unittest.mock import Mock

from lakehouse import databricks_assessment
from lakehouse.databricks_assessment import denied, reconcile, volume_file
from lakehouse.uc_storage import identifier


class DatabricksAdapterTests(unittest.TestCase):
    def test_rejects_unsafe_identifiers_and_volume_traversal(self):
        for value in ('catalog.schema.table; DROP TABLE x', 'one.two', 'a.b.`x`'):
            with self.assertRaises(ValueError):
                identifier(value)
        with self.assertRaises(ValueError):
            volume_file('/Volumes/catalog/schema/volume/../other/file.json')
        self.assertEqual(identifier('portfolio.assessment.meridian_run_claims'),
                         'portfolio.assessment.meridian_run_claims')

    def test_only_actual_authorization_errors_count_as_denial(self):
        class Denial(Exception):
            def getCondition(self):
                return 'INSUFFICIENT_PERMISSIONS'
        self.assertEqual(denied(Mock(side_effect=Denial()))['observed'], 'denied')
        with self.assertRaises(FileNotFoundError):
            denied(Mock(side_effect=FileNotFoundError('missing is not denied')))
        with self.assertRaises(PermissionError):
            denied(lambda: None)

    def test_independent_digest_and_money_must_match(self):
        expected = {'claims': 2, 'incurred_cents': 100, 'bronze_rows': 3, 'claim_rows_sha256': 'abc'}
        reconcile(expected, dict(expected))
        for key in expected:
            with self.assertRaisesRegex(ValueError, key):
                reconcile(expected, {**expected, key: 'changed'})

    def test_databricks_exec_without_file_retains_source_hashes(self):
        path = Path(databricks_assessment.__file__).resolve()
        namespace = {'__name__': 'databricks_task_under_test'}
        exec(compile(path.read_bytes(), str(path), 'exec'), namespace)
        self.assertNotIn('__file__', namespace)
        expected = {name: hashlib.sha256((path.parent / name).read_bytes()).hexdigest()
                    for name in ('databricks_assessment.py', 'claims_job.py', 'uc_storage.py')}
        self.assertEqual(namespace['source_hashes'](), expected)

    def test_typed_java_permission_denial_is_distinct_from_missing_resource(self):
        error = RuntimeError('wrapped Java failure')
        error.java_exception = Mock()
        error.java_exception.getClass.return_value.getName.return_value = (
            'com.databricks.sql.managedcatalog.acl.UnauthorizedAccessException')
        self.assertEqual(denied(Mock(side_effect=error))['observed'], 'denied')
        error.java_exception.getClass.return_value.getName.return_value = 'java.io.FileNotFoundException'
        with self.assertRaises(RuntimeError):
            denied(Mock(side_effect=error))
