"""Assemble the deployable static site: UI + published data artifacts."""
from __future__ import annotations

import shutil
from pathlib import Path

from pipeline import config as C

SITE = C.ROOT / "site"


def build(site_dir: Path | None = None) -> dict:
    site = site_dir or SITE
    if site.exists():
        shutil.rmtree(site)
    site.mkdir(parents=True)

    shutil.copy2(C.ROOT / "ui" / "index.html", site / "index.html")
    (site / ".nojekyll").write_text("")   # keep Pages from mangling paths

    shutil.copytree(C.DATA / "v", site / "data" / "v")
    shutil.copy2(C.DATA / "latest.json", site / "data" / "latest.json")
    if (C.DATA / "runs.json").exists():
        shutil.copy2(C.DATA / "runs.json", site / "data" / "runs.json")

    files = list(site.rglob("*"))
    return {
        "site_dir": str(site),
        "files": sum(1 for f in files if f.is_file()),
        "bytes": sum(f.stat().st_size for f in files if f.is_file()),
    }


if __name__ == "__main__":
    import json
    print(json.dumps(build(), indent=2))
