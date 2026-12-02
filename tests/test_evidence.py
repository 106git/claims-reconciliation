import json
import tempfile
import threading
import unittest
from unittest.mock import patch
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from modernisation import evidence, interface


class EvidenceTests(unittest.TestCase):
    def test_missing_invalid_and_allowlisted_artifacts(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'spark-job.json').write_text('{invalid')
            (root / 'access-assessment.json').write_text('[]')
            (root / 'secrets.json').write_text('{"secret":"never serve"}')
            result = evidence.catalog(root)['artifacts']
            self.assertEqual(result['spark']['status'], 'unavailable')
            self.assertEqual(result['access']['status'], 'unavailable')
            self.assertEqual(result['migration']['status'], 'missing')
            self.assertNotIn('secrets', result)

    def test_reviewed_sources_exclude_unknown_files_and_escaping_paths(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "secret.txt").write_text("never serve")
            result = evidence.sources(root)
            self.assertEqual(set(result), set(evidence.SOURCES))
            self.assertNotIn("secret", result)
            self.assertTrue(all(x["status"] == "unavailable" for x in result.values()))
        actual = evidence.sources()
        self.assertEqual(actual["dbt"]["status"], "available")
        self.assertIn("incremental", actual["dbt"]["text"])

    def test_http_read_only_artifact_and_missing_route(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            recorded = {'tables': {'fact_claim': {'rows': 2}}, 'run_directory': 'private-local-path'}
            content = json.dumps(recorded)
            artifact = root / 'lakehouse-assessment.json'
            artifact.write_text(content)
            server = interface.make_server(root / 'warehouse.sqlite', 0, root)
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            base = f'http://127.0.0.1:{server.server_port}'
            try:
                with urlopen(base + '/api/evidence', timeout=10) as response:
                    self.assertIn("default-src 'self'", response.headers['Content-Security-Policy'])
                    result = json.load(response)['artifacts']['migration']
                self.assertEqual(result['status'], 'available')
                self.assertEqual(result['data']['tables']['fact_claim']['rows'], 2)
                self.assertNotIn('run_directory', result['data'])
                self.assertEqual(len(result['sha256']), 64)
                self.assertEqual(artifact.read_text(), content)
                with urlopen(base + "/walkthrough", timeout=10) as response:
                    self.assertIn(b'<video id="film"', response.read())
                    self.assertIn("script-src 'self'", response.headers['Content-Security-Policy'])
                with self.assertRaises(HTTPError) as unknown:
                    urlopen(base + '/walkthrough/private.txt', timeout=10)
                self.assertEqual(unknown.exception.code, 404)
                # A tiny fake movie verifies seeking without requiring rendered artifacts in CI.
                (root / "artifacts" / "walkthrough").mkdir(parents=True)
                (root / "artifacts" / "walkthrough" / "meridian-assessment.mp4").write_bytes(b"0123456789")
                fake_web = root / "modernisation" / "web"
                with patch.object(interface, 'WEB', fake_web):
                    request = Request(base + '/walkthrough/film.mp4', headers={'Range': 'bytes=2-5'})
                    with urlopen(request, timeout=10) as response:
                        self.assertEqual(response.status, 206)
                        self.assertEqual(response.read(), b'2345')
                        self.assertEqual(response.headers['Content-Range'], 'bytes 2-5/10')
                    request = Request(base + '/walkthrough/film.mp4', headers={'Range': 'bytes=30-40'})
                    with self.assertRaises(HTTPError) as invalid_range:
                        urlopen(request, timeout=10)
                    self.assertEqual(invalid_range.exception.code, 416)
                with urlopen(base + "/api/engineering", timeout=10) as response:
                    sources = json.load(response)
                self.assertEqual(set(sources), set(evidence.SOURCES))
                with self.assertRaises(HTTPError) as caught:
                    urlopen(base + '/api/evidence/secrets.json', timeout=10)
                self.assertEqual(caught.exception.code, 404)
                with urlopen(base + '/evidence.js', timeout=10) as response:
                    self.assertIn(b'async function renderEvidence', response.read())
            finally:
                server.shutdown()
                server.server_close()
                worker.join()
