"""Write the site's docs/data/hive.json (the Hive tab) from results/hive/*.json.

The Delta grid's renderer (render_delta.py) on the Hive rows: the same cell rule, column order and
JSON. hive_capability.yml's publish job runs it.

    python .github/scripts/capability/render_hive.py [results-dir] [site-json]
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from render_readme import SITE_KEY, _one_line, cell, load

ENGINES = ("spark", "duckdb", "polars", "sail", "chdb", "databend", "iceblood")

MANIFEST, LOG, FOLDER = "Symlink manifest", "File list from a log", "Table over a folder"
FILES = "Raw files"
# (group, row label, probe key), the keys in hive_probe.PROBES.
TABLE = [
    (MANIFEST, "Read a table through its manifests", "manifest_read"),
    (MANIFEST, "Partition column from the manifest's folder", "manifest_partition"),
    (MANIFEST, "Partition filter opens only its files", "manifest_prune"),
    (MANIFEST, "File added to the manifest: read by the next query", "manifest_update"),
    (LOG, "Read an explicit list of CSVs", "list_read"),
    (LOG, "List read from the log in the same statement", "list_statement"),
    (LOG, "List read from the log in SQL alone", "list_session"),
    (LOG, "Filter on the log opens only the matching files", "list_log_filter"),
    (LOG, "Source file name as a column", "list_filename"),
    (LOG, "Filter on the file name opens only that file", "list_filename_filter"),
    (FOLDER, "CREATE TABLE with the CSV format and a location", "table_folder"),
    (FOLDER, "Partition column from the dt= folders", "table_partition"),
    (FOLDER, "Partition filter opens only its files", "table_prune"),
    (FOLDER, "File added to the folder: read by the next query", "table_new_file"),
    (FOLDER, "DROP TABLE leaves the files", "table_drop"),
    (FILES, "Derive the date from YYYY/MM/DD folders", "calendar_date"),
    (FILES, "Date filter opens only matching YYYY/MM/DD folders", "calendar_prune"),
    (FILES, "Parquet list: skip a missing path, reject corruption", "parquet_missing"),
    (FILES, "Parquet globs: skip an empty match, reject corruption", "parquet_glob"),
    (FILES, "XML: read repeated records", "read_xml"),
    (FILES, "Fixed width: read fields by position", "read_fixed"),
    (FILES, "Excel: statement with headers on row 8", "read_excel"),
]


def site_matrix(data: dict) -> dict:
    """The grid for the site. Each cell is {"o": outcome, "n": what came back}."""
    engines = [e for e in ENGINES if e in data]
    by_key = {e: {r["key"]: r for r in data[e]["rows"]} for e in engines}
    rows = []
    for group, label, key in TABLE:
        cells = {}
        for e in engines:
            outcome, why = cell(by_key[e], [key])
            if group == FILES and outcome == "supported":
                why = [by_key[e][key]]
            note = "; ".join(_one_line(r["detail"], 220) for r in why)
            cells[e] = {"o": outcome, **({"n": note} if note else {})}
        rows.append({"group": group, "label": label, "cells": cells})
    engines.sort(key=lambda e: -sum(r["cells"][e]["o"] == "supported" for r in rows))
    for r in rows:
        r["cells"] = {SITE_KEY[e]: r["cells"][e] for e in engines}
    return {
        "engines": {
            SITE_KEY[e]: {k: data[e][k] for k in ("version", "run", "url", "date")} for e in engines
        },
        "groups": [FOLDER, MANIFEST, LOG, FILES],
        "rows": rows,
    }


def main() -> int:
    results = Path(sys.argv[1] if len(sys.argv) > 1 else "results/hive")
    site = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/data/hive.json")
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
