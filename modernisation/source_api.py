"""Local paginated HTTP API, with deterministic transient failures for recovery demonstrations."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse


def make_server(root: Path, port: int = 8765, fail_first: int = 0,
                page_size: int = 4) -> ThreadingHTTPServer:
    remaining = fail_first

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            nonlocal remaining
            parsed = urlparse(self.path)
            if parsed.path != "/claims":
                self.send_error(404)
                return
            if remaining > 0:
                remaining -= 1
                self.send_error(503, "Synthetic upstream unavailable")
                return
            try:
                offset = int(parse_qs(parsed.query).get("offset", ["0"])[0])
                if offset < 0:
                    raise ValueError("negative offset")
            except ValueError:
                self.send_error(400)
                return
            records = json.loads((root / "claims.json").read_text(encoding="utf-8"))
            # Append-only journal pagination; offsets are stable while a run is in flight.
            body = json.dumps({"schema_version": 1, "records": records[offset:offset + page_size],
                               "next_offset": min(offset + page_size, len(records)),
                               "has_more": offset + page_size < len(records)}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)

