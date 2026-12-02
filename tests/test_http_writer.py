"""A follow-up request may start as soon as response headers reach the client."""
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from modernisation import interface


class WriterResponseTests(unittest.TestCase):
    def test_completed_write_releases_lock_before_response_delivery(self):
        with tempfile.TemporaryDirectory() as folder:
            server = interface.make_server(Path(folder) / "warehouse.sqlite", 0)
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            base = f"http://127.0.0.1:{server.server_port}"
            observed = []
            original = server.RequestHandlerClass.send_json
            try:
                with urlopen(base + "/api/session", timeout=5) as response:
                    token = json.load(response)["token"]

                def post(route):
                    request = Request(base + route, data=b"{}", headers={
                        "Content-Type": "application/json", "X-Control-Token": token,
                        "X-Demo-Actor": "operator-1"})
                    try:
                        with urlopen(request, timeout=5) as response:
                            return response.status
                    except HTTPError as error:
                        with error:
                            error.read()
                            return error.code

                def deliver(handler, status, value):
                    if handler.path == "/missing-first" and status == 404:
                        # Force the next request before response delivery returns,
                        # rather than relying on scheduler luck to expose the race.
                        observed.append(post("/missing-followup"))
                    original(handler, status, value)

                with patch.object(server.RequestHandlerClass, "send_json", deliver):
                    self.assertEqual(post("/missing-first"), 404)
                self.assertEqual(observed, [404], "Completed writer must not cause a spurious 409")
            finally:
                server.shutdown()
                server.server_close()
                worker.join()
