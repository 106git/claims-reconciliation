import json
from contextlib import contextmanager
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen
from unittest.mock import patch

from modernisation import interface, source_api
from modernisation.pipeline import connect, land, quality_gate, run, summary, transform, validate
from modernisation.synthetic import generate


@contextmanager
def open_db(path):
    db = connect(path)
    try:
        with db:
            yield db
    finally:
        db.close()


class PipelineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "sources"
        self.db_path = Path(self.temp.name) / "warehouse.sqlite"
        generate(self.root)
        self.server = source_api.make_server(self.root, 0)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.temp.cleanup()

    def execute(self, fail_after_pages=None):
        return run(self.db_path, self.root, self.url, fail_after_pages)

    def test_baseline_reconciliation_and_invalid_records(self) -> None:
        result = self.execute()
        self.assertEqual((result["bronze_records"], result["quarantined_records"], result["claims"],
                          result["incurred_cents"]), (40, 4, 12, 780000))
        self.assertTrue(all(row["unexplained_count"] == 0 for row in result["reconciliation"]))
        self.assertEqual(result["customer_versions"], 12)

    def test_idempotent_replay(self) -> None:
        first = self.execute()
        second = self.execute()
        for key in ("bronze_records", "claims", "incurred_cents", "reconciliation"):
            self.assertEqual(first[key], second[key])
        with open_db(self.db_path) as db:
            db.execute("DELETE FROM checkpoints")
        replay = self.execute()
        self.assertEqual(first["bronze_records"], replay["bronze_records"])

    def test_failure_recovery_from_committed_page(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "Injected failure"):
            self.execute(1)
        with open_db(self.db_path) as db:
            self.assertEqual(db.execute("SELECT offset FROM checkpoints").fetchone()[0], 4)
            self.assertEqual(db.execute("SELECT count(*) FROM bronze WHERE source='claims'").fetchone()[0], 4)
        recovered = self.execute()
        self.assertEqual(recovered["claims"], 12)
        self.assertEqual([r["status"] for r in recovered["runs"]], ["succeeded", "failed"])

    def test_incremental_revisions_and_scd2_temporal_join(self) -> None:
        self.execute()
        generate(self.root, 2)
        result = self.execute()
        self.assertEqual((result["bronze_records"], result["customer_versions"], result["claims"],
                          result["incurred_cents"]), (43, 13, 13, 810000))
        with open_db(self.db_path) as db:
            rows = db.execute("SELECT valid_from,valid_to,is_current FROM dim_customer "
                              "WHERE customer_id='CUS-001' ORDER BY valid_from").fetchall()
            self.assertEqual([tuple(r) for r in rows], [("2026-01-01", "2026-02-01", 0),
                                                      ("2026-02-01", None, 1)])
            self.assertEqual(db.execute("SELECT customer_key FROM fact_claim WHERE claim_id='CLM-001'")
                             .fetchone()[0], "CUS-001:2")
            self.assertEqual(db.execute("SELECT offset FROM checkpoints").fetchone()[0], 17)

    def test_schema_drift_quarantined(self) -> None:
        self.execute()
        records = json.loads((self.root / "claims.json").read_text())
        records.append({**records[0], "claim_id": "CLM-DRIFT", "unexpected": True})
        (self.root / "claims.json").write_text(json.dumps(records))
        result = self.execute()
        self.assertEqual(result["quarantined_records"], 5)
        self.assertEqual(result["claims"], 12)
        self.assertTrue(any("schema mismatch" in r["reason"] for r in result["quarantine"]))

    def test_conflicting_revision_is_not_silently_overwritten(self) -> None:
        self.execute()
        with open_db(self.db_path) as db:
            original = json.loads(db.execute("SELECT payload FROM silver WHERE source='claims' LIMIT 1")
                                  .fetchone()[0])
            land(db, "claims", [{**original, "incurred_cents": 999}])
        with open_db(self.db_path) as db:
            transform(db)
            self.assertEqual(summary(db)["quarantined_records"], 5)
            self.assertEqual(summary(db)["incurred_cents"], 780000)

    def test_historical_policy_assignment_preserves_old_claim_join(self) -> None:
        self.execute()
        with open_db(self.db_path) as db:
            # A later reassignment must not change the customer on an earlier valuation.
            land(db, "policies", [{"policy_id": "POL-001", "customer_id": "CUS-LATE", "revision": 2,
                                   "effective_at": "2026-02-02", "product": "Motor", "premium_cents": 100}])
            land(db, "customers", [{"customer_id": "CUS-LATE", "revision": 1, "effective_at": "2026-02-01",
                                    "name": "Synthetic Late", "state": "NSW"}])
        with open_db(self.db_path) as db:
            transform(db)
            self.assertEqual(summary(db)["claims"], 12)
            self.assertEqual(summary(db)["customer_versions"], 13)
            self.assertEqual(db.execute("SELECT customer_key FROM fact_claim WHERE claim_id='CLM-001'")
                             .fetchone()[0], "CUS-001:1")

    def test_model_quality_failure_rolls_back_publication(self) -> None:
        self.execute()
        with open_db(self.db_path) as db:
            land(db, "customers", [{"customer_id": "CUS-NEW", "revision": 1, "effective_at": "2026-01-01",
                                    "name": "Synthetic New", "state": "NSW"}])
        with open_db(self.db_path) as db:
            with patch("modernisation.pipeline.quality_gate", side_effect=ValueError("Injected quality failure")):
                with self.assertRaisesRegex(ValueError, "quality failure"):
                    transform(db)
            self.assertEqual(summary(db)["customer_versions"], 12)

    def test_quality_gate_detects_financial_drift(self) -> None:
        self.execute()
        with open_db(self.db_path) as db:
            db.execute("DROP VIEW fact_claim")
            db.execute("CREATE VIEW fact_claim AS SELECT 1 AS incurred_cents")
            with self.assertRaisesRegex(ValueError, "Silver to Gold"):
                quality_gate(db)

    def test_api_retries_transient_failure(self) -> None:
        flaky = source_api.make_server(self.root, 0, fail_first=2)
        thread = threading.Thread(target=flaky.serve_forever, daemon=True)
        thread.start()
        try:
            result = run(self.db_path, self.root, f"http://127.0.0.1:{flaky.server_port}")
            self.assertEqual(result["claims"], 12)
        finally:
            flaky.shutdown()
            flaky.server_close()
            thread.join()

    def test_retry_exhaustion_preserves_checkpoint(self) -> None:
        flaky = source_api.make_server(self.root, 0, fail_first=3)
        thread = threading.Thread(target=flaky.serve_forever, daemon=True)
        thread.start()
        try:
            with self.assertRaises(HTTPError):
                run(self.db_path, self.root, f"http://127.0.0.1:{flaky.server_port}")
            with open_db(self.db_path) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM checkpoints").fetchone()[0], 0)
                self.assertEqual(db.execute("SELECT status FROM runs").fetchone()[0], "failed")
            self.assertEqual(self.execute()["claims"], 12)
        finally:
            flaky.shutdown()
            flaky.server_close()
            thread.join()

    def test_validation_strict_types_dates_and_required_fields(self) -> None:
        record = json.loads((self.root / "claims.json").read_text())[0]
        for change in ({"revision": True}, {"revision": 1.5}, {"effective_at": "not-a-date"},
                       {"effective_at": "20260101"}, {"incurred_cents": -1},
                       {"status": "unknown"}, {"policy_id": None}):
            with self.subTest(change=change), self.assertRaises((ValueError, TypeError)):
                validate("claims", {**record, **change})
        del record["policy_id"]
        with self.assertRaises(ValueError):
            validate("claims", record)

    def test_invalid_cursor_does_not_commit_a_page(self) -> None:
        with patch("modernisation.pipeline.fetch_page", return_value={
            "records": [], "next_offset": 7, "has_more": True
        }), self.assertRaisesRegex(ValueError, "cursor"):
            self.execute()
        with open_db(self.db_path) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM checkpoints").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM bronze WHERE source='claims'").fetchone()[0], 0)

    def test_late_parent_reprocesses_previous_quarantine(self) -> None:
        self.execute()
        records = json.loads((self.root / "customers.json").read_text())
        records.append({"customer_id": "CUS-999", "revision": 1, "effective_at": "2026-01-01",
                        "name": "Synthetic Late Parent", "state": "NSW"})
        (self.root / "customers.json").write_text(json.dumps(records))
        result = self.execute()
        self.assertEqual(result["quarantined_records"], 3)
        self.assertEqual(next(r for r in result["reconciliation"] if r["source"] == "policies")
                         ["accepted_count"], 13)

    def test_api_envelope_schema_change_fails_without_advancing(self) -> None:
        with patch("modernisation.pipeline.json.load", return_value={"schema_version": 2}), \
                self.assertRaisesRegex(ValueError, "envelope schema"):
            self.execute()
        with open_db(self.db_path) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM checkpoints").fetchone()[0], 0)

    def test_http_analytics_matches_database(self) -> None:
        expected = self.execute()
        server = interface.make_server(self.db_path, 0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{server.server_port}/api/analytics") as response:
                actual = json.load(response)
            self.assertEqual(actual, expected)
            with urlopen(f"http://127.0.0.1:{server.server_port}/") as response:
                self.assertIn(b"<title>Insurance claims reconciliation</title>", response.read())
            with self.assertRaises(HTTPError):
                urlopen(f"http://127.0.0.1:{server.server_port}/unknown")
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


if __name__ == "__main__":
    unittest.main()

