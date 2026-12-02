"""Real dbt releases, independent controls and failure/crash-safe activation."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from uuid import uuid4
from unittest.mock import patch

import duckdb

from modernisation.coordination import WriterBusy, writer_lock
from modernisation.fixtures import generate_operations
from modernisation.pipeline import run
from modernisation.source_api import make_server
from scripts import publication

ROOT = Path(__file__).resolve().parents[1]


class PublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temp.name)
        cls.source = cls.root / 'source.sqlite'
        generate_operations(cls.root / 'sources', 60)
        server = make_server(cls.root / 'sources', 0, page_size=1000)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            run(cls.source, cls.root / 'sources', f'http://127.0.0.1:{server.server_port}')
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
        cls.base = cls.root / 'baseline'
        cls.baseline = publication.publish_reporting(cls.source, cls.base, full_refresh=True)

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def setUp(self):
        self.folder = self.root / uuid4().hex[:8]
        self.folder.mkdir()
        self.source_path = self.folder / 'source.sqlite'
        shutil.copy2(self.source, self.source_path)
        self.pub = self.folder / 'publication'
        shutil.copytree(self.base, self.pub)
        self.before_pointer = (self.pub / 'current.json').read_bytes()
        self.before_source = hashlib.sha256(self.source_path.read_bytes()).hexdigest()
        self.old = publication.resolve_current(self.pub)

    def assert_last_good(self):
        self.assertEqual((self.pub / 'current.json').read_bytes(), self.before_pointer)
        self.assertEqual(publication.resolve_current(self.pub), self.old)
        self.assertEqual(hashlib.sha256(self.source_path.read_bytes()).hexdigest(), self.before_source)

    def test_complete_release_reader_pinning_noop_stability_and_explicit_rollback(self):
        with duckdb.connect(str(self.old / 'warehouse.duckdb'), read_only=True) as reader:
            before = reader.execute('SELECT claim_key,revision,incurred_cents,model_updated_at FROM analytics.fact_claim ORDER BY claim_key').fetchall()
            result = publication.publish_reporting(self.source_path, self.pub)
            current = publication.resolve_current(self.pub)
            self.assertNotEqual(current, self.old)
            self.assertEqual(result['pointer']['previous_release_id'], self.old.name)
            self.assertEqual(result['validation']['claim_attribution_rows'], 60)
            self.assertTrue(result['validation']['all_seven_csv_tables_exact'])
            # A reader pinned before activation still reads a complete old version.
            self.assertEqual(before, reader.execute('SELECT claim_key,revision,incurred_cents,model_updated_at FROM analytics.fact_claim ORDER BY claim_key').fetchall())
            with duckdb.connect(str(current / 'warehouse.duckdb'), read_only=True) as new:
                self.assertEqual(before, new.execute('SELECT claim_key,revision,incurred_cents,model_updated_at FROM analytics.fact_claim ORDER BY claim_key').fetchall())
            restored = publication.activate_release(self.pub, self.old.name)
            self.assertEqual(restored['release_id'], self.old.name)
            self.assertEqual(publication.resolve_current(self.pub), self.old)
        self.assertEqual(hashlib.sha256(self.source_path.read_bytes()).hexdigest(), self.before_source)

    def test_model_failure_preserves_last_good_and_retains_candidate(self):
        with patch('scripts.publication.build', side_effect=RuntimeError('injected dbt failure')):
            with self.assertRaisesRegex(RuntimeError, 'injected'):
                publication.publish_reporting(self.source_path, self.pub)
        self.assert_last_good()
        self.assertEqual(len(list((self.pub / '.staging').iterdir())), 2)

    def test_financial_drift_blocks_activation(self):
        original = publication.export
        def corrupt(warehouse, output):
            with duckdb.connect(str(warehouse)) as db:
                db.execute("UPDATE analytics.fact_claim SET incurred_cents=incurred_cents+1 WHERE claim_id='CLM-00001'")
            return original(warehouse, output)
        with patch('scripts.publication.export', corrupt):
            with self.assertRaisesRegex(ValueError, 'reconcil'):
                publication.publish_reporting(self.source_path, self.pub)
        self.assert_last_good()

    def test_missing_export_blocks_activation(self):
        original = publication.export
        def truncate(warehouse, output):
            result = original(warehouse, output)
            (output / 'fact_claim.csv').unlink()
            return result
        with patch('scripts.publication.export', truncate):
            with self.assertRaises(duckdb.IOException):
                publication.publish_reporting(self.source_path, self.pub)
        self.assert_last_good()

    def test_pointer_replace_failure_keeps_last_good(self):
        original = publication.os.replace
        def fail_pointer(source, target):
            if Path(target).resolve() == (self.pub / 'current.json').resolve():
                raise PermissionError('injected pointer replacement failure')
            return original(source, target)
        with patch('scripts.publication.os.replace', fail_pointer):
            with self.assertRaisesRegex(PermissionError, 'injected pointer'):
                publication.publish_reporting(self.source_path, self.pub)
        self.assert_last_good()
        self.assertEqual(len(list((self.pub / 'versions').iterdir())), 2)

    def test_reader_detects_tampering_and_rejects_release_traversal(self):
        with self.assertRaisesRegex(ValueError, 'Invalid reporting release'):
            publication.activate_release(self.pub, '../other')
        target = self.old / 'report/fact_claim.csv'
        target.write_bytes(target.read_bytes() + b'changed')
        with self.assertRaisesRegex(ValueError, 'artifact changed'):
            publication.resolve_current(self.pub)
        self.assertEqual((self.pub / 'current.json').read_bytes(), self.before_pointer)

    def test_unlisted_artifacts_are_rejected(self):
        (self.old / 'report/assessment_snapshots.csv').write_text('unexpected file')
        with self.assertRaisesRegex(ValueError, 'unlisted'):
            publication.resolve_current(self.pub)

    def test_metadata_control_mismatch_is_rejected(self):
        history = self.old / 'report/assessment_snapshots.csv'
        history.write_text('claims,incurred_cents,net_paid_cents,outstanding_cents\n0,0,0,0\n')
        with self.assertRaisesRegex(ValueError, 'Latest assessment snapshot'):
            publication.validate_candidate(self.source_path, self.old / 'warehouse.duckdb', self.old / 'report')

    def test_windows_path_budget_fails_before_candidate_creation(self):
        if os.name != 'nt':
            self.skipTest('Windows-specific path budget')
        deep = self.folder / ('long-root-' * 20)
        with self.assertRaisesRegex(ValueError, 'path budget'):
            publication.publish_reporting(self.source_path, deep)
        self.assertFalse(deep.exists())

    def test_manifest_identity_mismatch_cannot_be_activated(self):
        manifest = self.old / 'manifest.json'
        data = json.loads(manifest.read_text())
        data['release_id'] = 'incorrect'
        manifest.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, 'identity mismatch'):
            publication._commit_pointer(self.pub, self.old.name, None)
        self.assertEqual((self.pub / 'current.json').read_bytes(), self.before_pointer)

    def test_process_killed_before_activation_preserves_reader_and_releases_both_guards(self):
        code = '''import sys
from pathlib import Path
from scripts import publication
original=publication._commit_pointer
def paused(*args):
    print("READY_TO_ACTIVATE",flush=True)
    sys.stdin.read()
    return original(*args)
publication._commit_pointer=paused
publication.publish_reporting(Path(sys.argv[1]),Path(sys.argv[2]))
'''
        env = os.environ.copy()
        env['PYTHONPATH'] = str(ROOT)
        proc = subprocess.Popen([sys.executable, '-c', code, str(self.source_path), str(self.pub)],
                                cwd=ROOT, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)
        ready = threading.Event()
        output = []
        def drain():
            for line in proc.stdout:
                output.append(line)
                if 'READY_TO_ACTIVATE' in line:
                    ready.set()
        thread = threading.Thread(target=drain, daemon=True)
        thread.start()
        try:
            self.assertTrue(ready.wait(45), ''.join(output)[-4000:])
            self.assert_last_good()
            with self.assertRaises(WriterBusy):
                publication.publish_reporting(self.source_path, self.pub)
            with self.assertRaises(WriterBusy):
                with writer_lock(self.source_path):
                    pass
            with closing(duckdb.connect(str(self.old / 'warehouse.duckdb'), read_only=True)) as reader:
                self.assertEqual(reader.execute('SELECT count(*) FROM analytics.fact_claim').fetchone()[0], 60)
            proc.kill()
            proc.wait(timeout=10)
            thread.join(timeout=5)
            self.assert_last_good()
            with writer_lock(self.source_path), writer_lock(self.pub / 'current.json'):
                pass
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=10)
            thread.join(timeout=5)
            for stream in (proc.stdin, proc.stdout):
                if stream is not None:
                    stream.close()

