"""Write the site's docs/data/parquet.json (the Power BI tab) from results/parquet/*.json.

The Hive grid's cell rule, column order and JSON (render_hive.py) on parquet_layout.py's readings.
Every cell carries its reading, a yes too: the measured layout is what the tab is for.

    python .github/scripts/capability/render_parquet.py [results-dir] [site-json]
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from parquet_layout import CHECKS, DEFAULT, RECIPES, TUNED
from render_readme import SITE_KEY, _one_line, load

GROUPS = {DEFAULT: "Default settings", TUNED: "Tuned for Power BI"}
TABLE = [
    (GROUPS[variant], label, f"{variant}_{check}")
    for variant in GROUPS
    for check, label in CHECKS.items()
    if (variant, check) != (DEFAULT, "sorted")
]


def site_matrix(data: dict) -> dict:
    """The grid for the site. Each cell is {"o": outcome, "n": the reading and the settings}."""
    engines = [e for e in RECIPES if e in data]
    by_key = {e: {r["key"]: r for r in data[e]["rows"]} for e in engines}
    engines.sort(key=lambda e: -sum(r["outcome"] == "supported" for r in by_key[e].values()))
    rows = []
    for group, label, key in TABLE:
        cells = {}
        for e in engines:
            reading = by_key[e][key]
            cells[SITE_KEY[e]] = {
                "o": reading["outcome"],
                "n": _one_line(reading["detail"], 420),
            }
        rows.append({"group": group, "label": label, "cells": cells})
    return {
        "engines": {
            SITE_KEY[e]: {k: data[e][k] for k in ("version", "run", "url", "date")} for e in engines
        },
        "groups": list(GROUPS.values()),
        "rows": rows,
    }


def main() -> int:
    results = Path(sys.argv[1] if len(sys.argv) > 1 else "results/parquet")
    site = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/data/parquet.json")
    data = load(results)
    site.parent.mkdir(parents=True, exist_ok=True)
    site.write_text(
        json.dumps(site_matrix(data), ensure_ascii=False, indent=1) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    print(f"wrote {site} from {', '.join(sorted(data))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
