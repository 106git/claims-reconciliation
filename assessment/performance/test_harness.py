"""Checks for independent-oracle edge cases and honest human-study scoring."""

import argparse
import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

from effort_study import start, submit
from run_tuned import independent_claim_rows
from scale_assessment import digest, distribution, oracle
from tuned_scale_assessment import frozen_server


class HarnessTests(unittest.TestCase):
    def test_frozen_http_feed_keeps_snapshot_and_validates_cursor(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            source = folder / "claims.json"
            source.write_text(
                json.dumps([{"claim_id": "A"}, {"claim_id": "B"}, {"claim_id": "C"}])
            )
            server = frozen_server(folder, page_size=2)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_port}"
                with urlopen(base + "/claims?offset=0") as response:
                    page = json.load(response)
                self.assertEqual(page["next_offset"], 2)
                self.assertTrue(page["has_more"])
                source.write_text("[]")
                with urlopen(base + "/claims?offset=2") as response:
                    page = json.load(response)
                self.assertEqual(page["records"], [{"claim_id": "C"}])
                self.assertEqual(page["next_offset"], 3)
                self.assertFalse(page["has_more"])
                for path, status in [("/claims?offset=-1", 400), ("/other", 404)]:
                    with self.assertRaises(HTTPError) as error:
                        urlopen(base + path)
                    self.assertEqual(error.exception.code, status)
            finally:
                server.shutdown()
                server.server_close()
                thread.join()

    def test_full_oracle_reconciles_financials_across_revisions_and_reversals(self):
        for n in (40, 75, 97, 120, 1200):
            rows = independent_claim_rows(n)
            expected = oracle(n)
            self.assertEqual(len(rows), n)
            self.assertEqual(
                sum(r[4] for r in rows), expected["incurred_cents"] + 10000
            )
            self.assertEqual(sum(r[11] for r in rows), expected["net_paid_cents"])
            self.assertEqual(
                sum(r[12] for r in rows), expected["outstanding_cents"] + 10000
            )
            self.assertEqual(rows[0][1:4], [3, "open", "2026-03-01"])
            if n >= 75:
                self.assertEqual(rows[74][11], 0)
            if n >= 97:
                self.assertLess(rows[96][12], 0)

    def test_fingerprints_distinguish_null_empty_boolean_and_integer(self):
        for a, b in [(None, ""), (True, 1), ("1", 1)]:
            self.assertNotEqual(digest([[a]]), digest([[b]]))

    def test_percentile_is_nearest_rank_and_keeps_sample_count(self):
        result = distribution(list(range(1, 21)))
        self.assertEqual(result["n"], 20)
        self.assertEqual(result["p95_seconds"], 19)
        self.assertEqual(result["median_seconds"], 10.5)

    def test_incorrect_human_answers_cannot_produce_savings_claim(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            (folder / "input-hashes.json").write_text("{}")
            answer = {
                "claims": 2,
                "incurred_aud": "10.00",
                "net_paid_aud": "2.00",
                "outstanding_aud": "8.00",
                "overpaid_claims": 0,
                "home_outstanding_aud": "8.00",
            }
            (folder / "answer-key.json").write_text(
                json.dumps({"A": answer, "B": answer})
            )
            for arm in ("manual", "assisted"):
                args = argparse.Namespace(
                    folder=folder, arm=arm, answers=folder / "answer.json"
                )
                start(args)
                (folder / "answer.json").write_text(
                    json.dumps(
                        answer | {"incurred_aud": "999.00", "active_seconds": 10}
                    )
                )
                submit(args)
                with self.assertRaises(ValueError):
                    submit(args)
            result = json.loads((folder / "human-study-results.json").read_text())
            self.assertFalse(result["valid_comparison"])
            self.assertFalse(result["generalisable_savings_claim"])
            self.assertNotIn("observed_percent_difference", result)

    def test_wall_time_without_active_time_cannot_produce_effort_savings(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            (folder / "input-hashes.json").write_text("{}")
            answer = {
                "claims": 2,
                "incurred_aud": "10.00",
                "net_paid_aud": "2.00",
                "outstanding_aud": "8.00",
                "overpaid_claims": 0,
                "home_outstanding_aud": "8.00",
            }
            (folder / "answer-key.json").write_text(
                json.dumps({"A": answer, "B": answer})
            )
            (folder / "answer.json").write_text(json.dumps(answer))
            for arm in ("manual", "assisted"):
                args = argparse.Namespace(
                    folder=folder, arm=arm, answers=folder / "answer.json"
                )
                start(args)
                submit(args)
            result = json.loads((folder / "human-study-results.json").read_text())
            self.assertFalse(result["valid_comparison"])
            self.assertNotIn("observed_active_seconds_difference", result)

    def test_changed_inputs_block_effort_comparison(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            (folder / "claims.csv").write_text("modified")
            (folder / "input-hashes.json").write_text(
                json.dumps({"claims.csv": "incorrect-digest"})
            )
            with self.assertRaisesRegex(ValueError, "Study input changed"):
                start(argparse.Namespace(folder=folder, arm="manual"))


if __name__ == "__main__":
    unittest.main()
