
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import yaml


@dataclass
class Project:
    root: Path
    name: str
    as_of: datetime | None  # pin "now" for freshness checks; None means use the real clock
    warehouse_file: str = "warehouse.duckdb"

    @property
    def warehouse(self) -> Path:
        return self.root / self.warehouse_file

    @property
    def manifest(self) -> Path:
        return self.root / "manifest.json"

    @property
    def checks(self) -> Path:
        return self.root / "checks.yml"

    @property
    def runs_dir(self) -> Path:
        return self.root / "runs"

    def now(self) -> datetime:
        return self.as_of or datetime.now()


def load_project(root: str | Path) -> Project:
    root = Path(root)
    cfg = {}
    if (root / "project.yml").exists():
        cfg = yaml.safe_load((root / "project.yml").read_text()) or {}
    wh = cfg.get("warehouse", "warehouse.duckdb")
    missing = [f for f in (wh, "manifest.json", "checks.yml", "runs") if not (root / f).exists()]
    if missing:
        raise FileNotFoundError(f"{root} is missing {', '.join(missing)} (try: pipeline-doctor demo {root})")
    as_of = cfg.get("as_of")
    return Project(root, cfg.get("name", root.name), datetime.fromisoformat(str(as_of)) if as_of else None, wh)
