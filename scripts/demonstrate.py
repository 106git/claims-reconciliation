"""Repeatable engineering demonstration and machine-readable measured evidence."""

import json
import logging
import sys
import threading
from pathlib import Path

from modernisation.pipeline import run
from modernisation.source_api import make_server
from modernisation.synthetic import generate


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    folder = Path(sys.argv[1] if len(sys.argv) > 1 else "artifacts/demonstration")
    db_path = folder / "warehouse.sqlite"
    if db_path.exists():
        raise SystemExit("Use a new output directory for reproducible baseline evidence; existing data retained.")
    root = folder / "sources"
    generate(root)
    server = make_server(root, 0, fail_first=1)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}"
    try:
        try:
            run(db_path, root, url, fail_after_pages=1)
        except RuntimeError as error:
            if "Injected failure" not in str(error):
                raise
        baseline = run(db_path, root, url)
        replay = run(db_path, root, url)
        generate(root, 2)
        incremental = run(db_path, root, url)
        assert baseline["claims"] == replay["claims"] == 12
        assert baseline["bronze_records"] == replay["bronze_records"] == 40
        assert incremental["claims"] == 13 and incremental["incurred_cents"] == 810000
        result = {"synthetic_only": True, "baseline": baseline, "replay": replay, "incremental": incremental}
        output = folder / "results.json"
        output.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(f"Measured demonstration written to {output}")
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


if __name__ == "__main__":
    main()
