"""Loopback control centre. Demo personas model workflow roles, not authenticated identities."""

import json
import logging
import secrets
import sqlite3
import threading
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from modernisation import evidence, operations
from modernisation.coordination import WriterBusy, writer_active, writer_lock
from modernisation.pipeline import connect, summary

LOG = logging.getLogger(__name__)
WEB = Path(__file__).parent / "web"


def make_server(db_path: Path, port: int = 8080, evidence_root: Path | None = None) -> ThreadingHTTPServer:
    with closing(connect(db_path)):
        pass
    writer = threading.Lock()
    token = secrets.token_urlsafe(32)
    last_error: str | None = None

    def worker(scenario: str, ready: threading.Event, outcome: dict[str, bool]) -> None:
        nonlocal last_error
        try:
            with writer_lock(db_path):
                outcome["started"] = True
                ready.set()
                operations.demonstration(db_path, scenario)
                last_error = None
        except WriterBusy:
            outcome["busy"] = True
        except Exception as error:
            last_error = str(error)
            LOG.exception("control_centre_demo_failed")
        finally:
            ready.set()
            writer.release()

    class Handler(BaseHTTPRequestHandler):
        def send_body(self, status: int, body: bytes, content_type: str,
                      headers: dict[str, str] | None = None) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self'; "
                             "script-src 'self'; img-src 'self' data:; frame-ancestors 'none'")
            self.end_headers()
            self.wfile.write(body)

        def send_json(self, status: int, value: Any) -> None:
            self.send_body(status, json.dumps(value).encode(), "application/json")

        def local_authorities(self) -> set[str]:
            port = server.server_port
            authorities = {f"127.0.0.1:{port}", f"localhost:{port}"}
            if port == 80:
                authorities.update({"127.0.0.1", "localhost"})
            return authorities

        def do_GET(self) -> None:
            if self.headers.get("Host") not in self.local_authorities():
                self.send_json(403, {"error": "Loopback Host required"})
                return
            parsed = urlparse(self.path)
            path = unquote(parsed.path)
            assets = {"/": ("index.html", "text/html; charset=utf-8"),
                      "/app.js": ("app.js", "text/javascript; charset=utf-8"),
                      "/evidence.js": ("evidence.js", "text/javascript; charset=utf-8"),
                      "/style.css": ("style.css", "text/css; charset=utf-8")}
            walkthrough_assets = {
                "/walkthrough": ("index.html", "text/html; charset=utf-8"),
                "/walkthrough/player.js": ("player.js", "text/javascript; charset=utf-8"),
                "/walkthrough/player.css": ("player.css", "text/css; charset=utf-8"),
                "/walkthrough/film.mp4": ("meridian-assessment.mp4", "video/mp4"),
                "/walkthrough/captions.vtt": ("captions.vtt", "text/vtt; charset=utf-8"),
                "/walkthrough/transcript.txt": ("transcript.txt", "text/plain; charset=utf-8"),
                "/walkthrough/provenance.json": ("provenance.json", "application/json"),
            }
            if path in walkthrough_assets:
                name, kind = walkthrough_assets[path]
                directory = WEB if name in {"index.html", "player.js", "player.css"} else WEB.parents[1] / "artifacts" / "walkthrough"
                if name == "index.html":
                    name = "walkthrough.html"
                target = directory / name
                if not target.is_file():
                    self.send_json(404, {"error": "Build the walkthrough with python -m scripts.walkthrough"})
                    return
                content = target.read_bytes()
                if kind == "video/mp4":
                    size = len(content)
                    span = self.headers.get("Range")
                    if span:
                        try:
                            if not span.startswith("bytes=") or "," in span:
                                raise ValueError("Unsupported byte range")
                            first, last = span[6:].split("-", 1)
                            start = int(first) if first else max(0, size - int(last))
                            end = min(int(last), size - 1) if first and last else size - 1
                            if start < 0 or start >= size or end < start:
                                raise ValueError("Unsatisfiable range")
                        except ValueError:
                            self.send_body(416, b"", kind, {"Content-Range": f"bytes */{size}"})
                            return
                        self.send_body(206, content[start:end + 1], kind,
                                       {"Accept-Ranges": "bytes", "Content-Range": f"bytes {start}-{end}/{size}"})
                        return
                    self.send_body(200, content, kind, {"Accept-Ranges": "bytes"})
                else:
                    self.send_body(200, content, kind)
                return
            if path in assets:
                name, kind = assets[path]
                self.send_body(200, (WEB / name).read_bytes(), kind)
                return
            if path == "/api/session":
                self.send_json(200, {"token": token, "actors": operations.ACTORS,
                                     "mode": "Local synthetic demo personas; not authentication"})
                return
            if path == "/api/engineering":
                self.send_json(200, evidence.sources())
                return
            if path == "/api/evidence":
                self.send_json(200, evidence.catalog(evidence_root or evidence.DEFAULT_ROOT))
                return
            try:
                with closing(sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                    db.row_factory = sqlite3.Row
                    db.execute("BEGIN")
                    query = parse_qs(parsed.query)
                    if path == "/api/analytics":
                        result = summary(db)
                    elif path == "/api/state":
                        result = operations.overview(db)
                        result["busy"] = writer.locked() or writer_active(db_path)
                        result["last_error"] = last_error
                    elif path == "/api/claims":
                        result = operations.list_claims(db, query.get("q", [""])[0],
                                                        query.get("state", [""])[0],
                                                        query.get("financial", [""])[0],
                                                        int(query.get("page", ["1"])[0]))
                    elif path.startswith("/api/claims/"):
                        result = operations.claim_trace(db, path.removeprefix("/api/claims/"))
                    elif path == "/api/exceptions":
                        result = {"records": operations.exceptions(db)}
                    elif path.startswith("/api/lineage/"):
                        result = operations.lineage_record(db, int(path.removeprefix("/api/lineage/")))
                    elif path == "/api/models":
                        result = operations.model_catalog()
                    else:
                        self.send_json(404, {"error": "Route not found"})
                        return
                self.send_json(200, result)
            except (ValueError, TypeError) as error:
                self.send_json(400, {"error": str(error)})
            except sqlite3.Error:
                LOG.exception("analytics_query_failed")
                self.send_json(503, {"error": "Published models unavailable; run the pipeline first"})

        def do_POST(self) -> None:
            expected_hosts = self.local_authorities()
            origin = self.headers.get("Origin")
            if (self.headers.get("Host") not in expected_hosts
                    or (origin and origin not in {"http://" + host for host in expected_hosts})
                    or self.headers.get("X-Control-Token") != token):
                self.send_json(403, {"error": "Local session token and same-origin request required"})
                return
            if self.headers.get("Content-Type", "").split(";")[0] != "application/json":
                self.send_json(415, {"error": "JSON request required"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 65536:
                    raise ValueError("Request must contain 1â€“65536 bytes")
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict):
                    raise ValueError("Request must be an object")
            except (ValueError, TypeError) as error:
                self.send_json(400, {"error": str(error)})
                return
            actor = self.headers.get("X-Demo-Actor", "viewer-1")
            if not writer.acquire(blocking=False):
                self.send_json(409, {"error": "A writer is active; wait for completion"})
                return
            transferred = False
            response_code = 200
            result: Any = {}
            try:
                if self.path == "/api/demo":
                    operations.require_role(actor, "operator")
                    scenario = body.get("scenario", "normal")
                    if scenario not in {"normal", "retry", "recovery"}:
                        raise ValueError("Unknown demonstration scenario")
                    ready = threading.Event()
                    outcome: dict[str, bool] = {}
                    thread = threading.Thread(target=worker, args=(scenario, ready, outcome), daemon=True)
                    thread.start()
                    transferred = True
                    ready.wait()  # Worker acquires the cross-process guard before acknowledging.
                    if outcome.get("started"):
                        self.send_json(202, {"started": True, "scenario": scenario})
                    elif outcome.get("busy"):
                        self.send_json(409, {"error": "A writer is active; wait for completion"})
                    else:
                        self.send_json(503, {"error": "Demo worker could not start; inspect the server log"})
                    return
                with writer_lock(db_path), closing(connect(db_path)) as db:
                    if self.path == "/api/corrections":
                        if not isinstance(body.get("payload"), dict) or not isinstance(body.get("reason"), str):
                            raise ValueError("Correction needs a payload object and reason")
                        result = {"correction_id": operations.propose(
                            db, int(body["raw_id"]), body["payload"], body["reason"], actor)}
                    elif self.path == "/api/review":
                        operations.review(db, int(body["correction_id"]), str(body["decision"]), actor)
                        result = {"reviewed": True}
                    elif self.path == "/api/replay":
                        result = operations.replay(db, int(body["correction_id"]), actor)
                    else:
                        response_code = 404
                        result = {"error": "Route not found"}
            except WriterBusy as error:
                response_code, result = 409, {"error": str(error)}
            except PermissionError as error:
                response_code, result = 403, {"error": str(error)}
            except (ValueError, TypeError, KeyError, sqlite3.IntegrityError) as error:
                response_code, result = 400, {"error": str(error)}
            except sqlite3.Error:
                LOG.exception("control_centre_write_failed")
                response_code, result = 503, {"error": "Database write failed; no partial correction published"}
            finally:
                if not transferred:
                    writer.release()
            # Finish synchronous writes before the client can issue its next request.
            self.send_json(response_code, result)

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    return server
