"""Build a reviewable source ZIP without environments, databases or private-system files."""

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

root = Path(__file__).resolve().parents[1]
paths = [root / name for name in ("README.md", "pyproject.toml", "requirements-dev.txt", "requirements-reporting.txt", "requirements-lock.txt", "requirements-lakehouse.txt", "requirements-walkthrough.txt", ".gitignore")]
for name in ("modernisation", "tests", "scripts", "docs", "infra", ".github", "reporting", "powerbi", "lakehouse", "snowflake"):
    paths.extend(p for p in (root / name).rglob("*") if p.is_file()
                 and not any(part in {"__pycache__", ".pbi", "target", "logs"} for part in p.relative_to(root).parts)
                 and not p.name.endswith((".lock", ".abf")))
paths.extend((root / "evidence").glob("*.txt"))
paths.extend((root / "evidence").glob("*.png"))
paths.extend((root / "evidence").glob("*.jpg"))
paths.extend((root / "evidence").glob("*.json"))
paths.extend((root / "evidence").glob("*.jsonl"))
paths.extend((root / "evidence").glob("*.log"))
paths.append(root / "evidence" / "demo" / "results.json")
paths.extend(p for p in (root / "artifacts" / "walkthrough").glob("*") if p.is_file())

target = root / "artifacts" / "meridian-control-centre.zip"
target.parent.mkdir(exist_ok=True)
with ZipFile(target, "w", compression=ZIP_DEFLATED) as archive:
    for path in sorted(paths):
        info = ZipInfo("insurance-modernisation/" + path.relative_to(root).as_posix(), (2026, 11, 2, 0, 0, 0))
        info.compress_type = ZIP_DEFLATED
        archive.writestr(info, path.read_bytes())
print(f"Source bundle: {target}")
