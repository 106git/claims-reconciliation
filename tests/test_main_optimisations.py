"""Publication migration, rollback and bulk handoff contracts."""
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import duckdb

from modernisation import source_api
from modernisation.pipeline import connect, drop_publication_objects, run, transform
from modernisation.synthetic import generate
from scripts.reporting import prepare


class MainOptimisationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.path = self.root / "source.sqlite"
        generate(self.root / "sources")
        server = source_api.make_server(self.root / "sources", 0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            run(self.path, self.root / "sources", f"http://127.0.0.1:{server.server_port}")
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def tearDown(self):
        self.temp.cleanup()

    def rows(self, db):
        return {name: sorted([tuple(r) for r in db.execute("SELECT * FROM " + name)], key=repr)
                for name in ("dim_customer", "dim_policy", "fact_claim", "fact_payment",
                             "claim_balances", "gold_finance", "gold_operations", "reconciliation")}

    def legacy(self, db):
        with db:
            db.execute("BEGIN")
            drop_publication_objects(db)
            for name in ("legacy_gold.sql", "legacy_operations.sql"):
                for statement in (Path(__file__).parent / "fixtures" / name).read_text().split(";"):
                    if statement.strip():
                        db.execute(statement)

    def test_legacy_upgrade_and_repeated_build_preserve_all_business_rows(self):
        db = connect(self.path)
        try:
            before = self.rows(db)
            self.legacy(db)
            self.assertEqual(before, self.rows(db))
            for _ in range(2):
                transform(db)
                self.assertEqual(before, self.rows(db))
                self.assertEqual(db.execute("SELECT type FROM sqlite_master WHERE name='dim_customer'").fetchone()[0], "table")
                self.assertIsNotNone(db.execute("SELECT name FROM sqlite_master WHERE name='payment_claim_lookup'").fetchone())
        finally:
            db.close()

    def test_failed_upgrade_rolls_back_legacy_schema_and_rows(self):
        db = connect(self.path)
        try:
            self.legacy(db)
            before = self.rows(db)
            schema_before = db.execute(
                "SELECT type,name,sql FROM sqlite_master ORDER BY type,name"
            ).fetchall()
            with patch("modernisation.pipeline.quality_gate", side_effect=ValueError("injected gate failure")):
                with self.assertRaisesRegex(ValueError, "injected"):
                    transform(db)
            self.assertEqual(before, self.rows(db))
            self.assertEqual(schema_before, db.execute(
                "SELECT type,name,sql FROM sqlite_master ORDER BY type,name"
            ).fetchall())
            self.assertEqual(db.execute("SELECT type FROM sqlite_master WHERE name='dim_customer'").fetchone()[0], "view")
        finally:
            db.close()

    def test_bulk_handoff_preserves_typed_values_and_cleans_spool(self):
        warehouse = self.root / "warehouse.duckdb"
        result = prepare(self.path, warehouse)
        db = connect(self.path)
        try:
            expected = [tuple(r) for r in db.execute(
                "SELECT b.raw_id,b.source,b.payload,coalesce(s.payload,b.payload),"
                "s.raw_id IS NOT NULL,q.reason,b.digest FROM bronze b LEFT JOIN silver s USING(raw_id) "
                "LEFT JOIN quarantine q USING(raw_id) ORDER BY b.raw_id")]
        finally:
            db.close()
        with duckdb.connect(str(warehouse)) as target:
            self.assertEqual(expected, target.execute("SELECT * FROM raw.bronze ORDER BY raw_id").fetchall())
        self.assertEqual(result["raw_records"], len(expected))
        self.assertFalse(list(self.root.glob(".meridian-handoff-*")))

    def test_empty_source_retains_typed_schema(self):
        empty = self.root / "empty.sqlite"
        db = connect(empty)
        transform(db)
        db.close()
        warehouse = self.root / "empty.duckdb"
        self.assertEqual(prepare(empty, warehouse), {"raw_records": 0, "accepted_versions": 0})
        with duckdb.connect(str(warehouse)) as target:
            self.assertEqual(target.execute("SELECT count(*) FROM raw.bronze").fetchone()[0], 0)
            self.assertEqual(target.execute("DESCRIBE raw.bronze").fetchall()[0][1], "BIGINT")

    def test_failed_bulk_replacement_preserves_previous_warehouse(self):
        warehouse = self.root / "rollback.duckdb"
        prepare(self.path, warehouse)
        original_connect = duckdb.connect
        with original_connect(str(warehouse)) as target:
            before = target.execute("SELECT * FROM raw.bronze ORDER BY raw_id").fetchall()

        class FailingConnection:
            def __enter__(self):
                self.db = original_connect(str(warehouse))
                return self

            def __exit__(self, *args):
                self.db.close()

            def execute(self, sql, *args):
                if sql.startswith("CREATE OR REPLACE TABLE raw.bronze"):
                    self.db.execute("DELETE FROM raw.bronze")
                    raise RuntimeError("injected bulk failure")
                return self.db.execute(sql, *args)

        with patch("scripts.reporting.duckdb.connect", return_value=FailingConnection()):
            with self.assertRaisesRegex(RuntimeError, "injected bulk"):
                prepare(self.path, warehouse)
        with original_connect(str(warehouse)) as target:
            self.assertEqual(before, target.execute("SELECT * FROM raw.bronze ORDER BY raw_id").fetchall())
        self.assertFalse(list(self.root.glob(".meridian-handoff-*")))
