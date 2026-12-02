"""Real process contention, HTTP responses and process-death recovery."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from modernisation import interface, operations, source_api
from modernisation.coordination import WriterBusy, writer_active, writer_lock
from modernisation.pipeline import connect, run
from modernisation.synthetic import generate

ROOT = Path(__file__).resolve().parents[1]


class CoordinationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.path = self.root / 'source.sqlite'
        self.processes = []

    def tearDown(self):
        for proc in self.processes:
            if proc.poll() is None:
                proc.terminate()
            proc.communicate(timeout=10)
        self.temp.cleanup()

    def holder(self):
        code = ('import sys;from pathlib import Path;from modernisation.coordination import writer_lock;'
                '\nwith writer_lock(Path(sys.argv[1])):\n print("READY",flush=True);sys.stdin.read()')
        env = os.environ.copy()
        env['PYTHONPATH'] = str(ROOT)
        proc = subprocess.Popen([sys.executable, '-c', code, str(self.path)], cwd=ROOT, env=env,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.processes.append(proc)
        self.assertEqual(proc.stdout.readline().strip(), 'READY')
        return proc

    def test_process_contention_rejects_pipeline_before_any_write_and_crash_releases(self):
        with closing(connect(path=self.path)):
            pass
        before = hashlib.sha256(self.path.read_bytes()).hexdigest()
        proc = self.holder()
        self.assertTrue(writer_active(self.path))
        with self.assertRaises(WriterBusy):
            run(db_path=self.path, root=self.root / 'absent', api_url='http://127.0.0.1:1')
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).hexdigest(), before)
        proc.kill()
        proc.communicate(timeout=10)
        with writer_lock(self.path):
            with writer_lock(self.path.parent / '.' / self.path.name):
                self.assertFalse(writer_active(self.path))  # Own-thread re-entry.
        self.assertTrue(self.path.with_name('source.sqlite.writer.lock').exists())
        self.assertFalse(writer_active(self.path))

    def test_thread_contention_and_exception_release(self):
        results = []
        def contend():
            try:
                with writer_lock(self.path):
                    results.append('incorrectly acquired')
            except WriterBusy:
                results.append('busy')
        with self.assertRaisesRegex(ValueError, 'injected'):
            with writer_lock(self.path):
                thread = threading.Thread(target=contend)
                thread.start()
                thread.join(timeout=5)
                self.assertFalse(thread.is_alive())
                raise ValueError('injected')
        self.assertEqual(results, ['busy'])
        with writer_lock(self.path):
            pass

    def test_foreign_writer_blocks_all_correction_operations(self):
        with closing(connect(self.path)) as db:
            self.holder()
            for action in [lambda: operations.propose(db, 1, {}, 'test reason', 'operator-1'),
                           lambda: operations.review(db, 1, 'approve', 'reviewer-1'),
                           lambda: operations.replay(db, 1, 'operator-1')]:
                with self.assertRaises(WriterBusy):
                    action()
            self.assertEqual(db.execute('SELECT count(*) FROM audit_log').fetchone()[0], 0)

    def test_http_sync_and_background_demo_return_409_for_external_writer(self):
        server = interface.make_server(self.path, 0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f'http://127.0.0.1:{server.server_port}'
        try:
            with urlopen(base + '/api/session', timeout=5) as response:
                token = json.load(response)['token']
            self.holder()
            with urlopen(base + '/api/state', timeout=5) as response:
                self.assertTrue(json.load(response)['busy'])
            for route, body in [('/api/demo', {'scenario': 'normal'}), ('/api/replay', {'correction_id': 1})]:
                request = Request(base + route, data=json.dumps(body).encode(), headers={
                    'Content-Type': 'application/json', 'X-Control-Token': token, 'X-Demo-Actor': 'operator-1'})
                with self.assertRaises(HTTPError) as error:
                    urlopen(request, timeout=5)
                self.assertEqual(error.exception.code, 409)
                error.exception.close()
            self.assertFalse((self.root / 'operations-sources').exists())
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_real_cli_keeps_guard_while_waiting_for_source_http(self):
        generate(self.root / 'sources')
        server = source_api.make_server(self.root / 'sources', 0)
        arrived, release = threading.Event(), threading.Event()
        handler = server.RequestHandlerClass
        original = handler.do_GET
        def delayed(request):
            arrived.set()
            release.wait(10)
            original(request)
        handler.do_GET = delayed
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        env = os.environ.copy()
        env['PYTHONPATH'] = str(ROOT)
        proc = subprocess.Popen([sys.executable, '-m', 'modernisation', 'run', '--db', str(self.path),
                                 '--root', str(self.root / 'sources'), '--api-url',
                                 f'http://127.0.0.1:{server.server_port}'], cwd=ROOT, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.processes.append(proc)
        try:
            self.assertTrue(arrived.wait(8), 'CLI did not request its source page')
            with self.assertRaises(WriterBusy):
                with writer_lock(self.path):
                    pass
            release.set()
            stdout, stderr = proc.communicate(timeout=20)
            self.assertEqual(proc.returncode, 0, stderr)
            self.assertEqual(json.loads(stdout)['claims'], 12)
            self.assertFalse(writer_active(self.path))
        finally:
            release.set()
            server.shutdown()
            server.server_close()
            thread.join()
