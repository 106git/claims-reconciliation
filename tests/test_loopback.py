import json
import tempfile
import threading
import unittest
from http.client import HTTPConnection
from pathlib import Path

from modernisation.interface import make_server


class LoopbackTests(unittest.TestCase):
    def test_session_is_only_available_at_loopback_authorities(self):
        with tempfile.TemporaryDirectory() as root:
            with make_server(Path(root) / "test.sqlite", 0) as server:
                thread = threading.Thread(target=server.serve_forever)
                thread.start()
                try:
                    for host, expected in [
                        (f"localhost:{server.server_port}", 200),
                        (f"127.0.0.1:{server.server_port}", 200),
                        (f"untrusted.invalid:{server.server_port}", 403),
                    ]:
                        with self.subTest(host=host):
                            client = HTTPConnection("127.0.0.1", server.server_port, timeout=5)
                            try:
                                client.request("GET", "/api/session", headers={"Host": host})
                                response = client.getresponse()
                                body = json.load(response)
                                self.assertEqual(response.status, expected)
                                self.assertEqual("token" in body, expected == 200)
                            finally:
                                client.close()
                finally:
                    server.shutdown()
                    thread.join()


if __name__ == "__main__":
    unittest.main()
