import unittest
from datetime import date

from scripts.sqlserver_assessment import canonical


class SqlServerAdapterTests(unittest.TestCase):
    def test_typed_export_preserves_signed_values_and_date_equivalence(self):
        sql = [['0007', -125, True, '2026-11-03', None, '']]
        warehouse = [['0007', -125, True, date(2026, 11, 3), None, '']]
        self.assertEqual(canonical(sql), canonical(warehouse))

    def test_reconciliation_does_not_hide_null_empty_or_type_changes(self):
        for left, right in [(None, ''), (1, '1'), (True, 1)]:
            self.assertNotEqual(canonical([[left]]), canonical([[right]]))
