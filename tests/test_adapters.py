import tempfile
import threading
import unittest
from pathlib import Path

from modernisation import source_api
from modernisation.adapters import adapt_external_csv, normalise_date, parse_currency_cents
from modernisation.pipeline import run

SAMPLE_FEED = Path(__file__).resolve().parents[1] / "examples" / "sample_claims_feed.csv"


class ExternalAdapterTests(unittest.TestCase):
    def test_currency_and_date_normalisation(self) -> None:
        self.assertEqual(parse_currency_cents("$1,250.50"), 125050)
        self.assertEqual(parse_currency_cents("-$50.00"), -5000)
        self.assertEqual(parse_currency_cents(" 980 "), 98000)
        with self.assertRaises(ValueError):
            parse_currency_cents("not-a-number")

        self.assertEqual(normalise_date("15/01/2026"), "2026-01-15")
        self.assertEqual(normalise_date("2026/01/05"), "2026-01-05")
        self.assertEqual(normalise_date("2026-01-20"), "2026-01-20")

    def test_external_csv_reconciles_with_zero_variance_and_quarantines_dirty_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            staged = Path(temp_dir) / "staged"
            db_path = Path(temp_dir) / "warehouse.sqlite"
            manifest = adapt_external_csv(SAMPLE_FEED, staged)
            self.assertEqual(manifest["rows_read"], 6)

            server = source_api.make_server(staged, 0)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                result = run(db_path, staged, f"http://127.0.0.1:{server.server_port}")
            finally:
                server.shutdown()
                server.server_close()
                thread.join()

            self.assertEqual(result["claims"], 3)
            self.assertEqual(result["incurred_cents"], 179575)
            self.assertEqual(result["quarantined_records"], 4)
            self.assertTrue(all(row["unexplained_count"] == 0 for row in result["reconciliation"]))
            reasons = {row["reason"] for row in result["quarantine"]}
            self.assertIn("invalid Australian state", reasons)
            self.assertIn("incurred_cents must be nonnegative", reasons)


if __name__ == "__main__":
    unittest.main()
