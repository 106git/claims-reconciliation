import argparse
import json
import logging
import threading
from pathlib import Path

from modernisation import interface, source_api, operations
from modernisation.coordination import writer_lock
from modernisation.pipeline import run
from modernisation.synthetic import generate


def main() -> None:
    parser = argparse.ArgumentParser(description="Synthetic insurance modernisation lab")
    parser.add_argument("command", choices=["generate", "source", "run", "demo", "serve", "control", "casebook"])
    parser.add_argument("--root", type=Path, default=Path("data/sources"))
    parser.add_argument("--db", type=Path)
    parser.add_argument("--evidence-root", type=Path, default=Path("evidence"))
    parser.add_argument("--scenario", choices=["normal", "retry", "recovery"], default="normal")
    parser.add_argument("--wave", type=int, choices=[1, 2], default=1)
    parser.add_argument("--port", type=int)
    parser.add_argument("--api-url", default="http://127.0.0.1:8765")
    parser.add_argument("--fail-first", type=int, default=0)
    parser.add_argument("--fail-after-pages", type=int)
    args = parser.parse_args()
    args.db = args.db or Path("data/control-centre/warehouse.sqlite" if args.command in {"control", "casebook"}
                              else "data/warehouse.sqlite")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if args.command == "casebook":
        result = operations.demonstration(args.db, args.scenario)
        print(json.dumps(result, indent=2))
    elif args.command == "control":
        if not args.db.exists():
            operations.demonstration(args.db, "normal")
        service = interface.make_server(args.db, args.port or 8088, args.evidence_root)
        print(f"Control centre: http://127.0.0.1:{service.server_port}", flush=True)
        try:
            service.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            service.server_close()
    elif args.command == "generate":
        generate(args.root, args.wave)
    elif args.command == "run":
        print(json.dumps(run(args.db, args.root, args.api_url, args.fail_after_pages), indent=2))
    elif args.command == "demo":
        with writer_lock(args.db):
            generate(args.root, args.wave)
            server = source_api.make_server(args.root, 0, args.fail_first)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                print(json.dumps(run(args.db, args.root, f"http://127.0.0.1:{server.server_port}",
                                     args.fail_after_pages), indent=2))
            finally:
                server.shutdown()
                server.server_close()
                thread.join()
    else:
        service = (source_api.make_server(args.root, args.port or 8765, args.fail_first)
                   if args.command == "source" else interface.make_server(args.db, args.port or 8080, args.evidence_root))
        print(f"Listening on http://127.0.0.1:{service.server_port}", flush=True)
        try:
            service.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            service.server_close()


if __name__ == "__main__":
    main()
