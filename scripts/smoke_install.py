"""Run with python -I to check a non-editable target install without checkout imports."""

import csv
import json
import sys
from pathlib import Path

project = Path(__file__).resolve().parents[1]
installed = project / "artifacts" / "installed-v2"
sys.path.insert(0, str(installed))

import modernisation  # noqa: E402
from modernisation.pipeline import connect, land, summary, transform  # noqa: E402
from modernisation.synthetic import generate  # noqa: E402

assert modernisation.__file__ is not None
assert Path(modernisation.__file__).is_relative_to(installed)
assets = Path(modernisation.__file__).parent
assert (assets / "web" / "index.html").is_file()
assert (assets / "web" / "app.js").is_file()
assert (assets / "web" / "evidence.js").is_file()
assert (assets / "web" / "style.css").is_file()
assert (assets / "sql" / "gold.sql").is_file()
assert (assets / "sql" / "operations.sql").is_file()
folder = project / "artifacts" / "install-smoke"
generate(folder / "sources")
db = connect(folder / "warehouse.sqlite")
try:
    with db:
        land(db, "customers", json.loads((folder / "sources" / "customers.json").read_text()))
        with (folder / "sources" / "policies.csv").open(newline="") as handle:
            land(db, "policies", list(csv.DictReader(handle)))
        land(db, "claims", json.loads((folder / "sources" / "claims.json").read_text()))
    transform(db)
    assert summary(db)["incurred_cents"] == 780000
    print("Isolated non-editable 0.2 install: SQL, HTML, JS, CSS, generator and transformations passed")
finally:
    db.close()
