"""Fold one capability run's readings into results/capability/ (or results/delta/), at publish time.

A run that asks some probes (CAPABILITY_PROBES) wrote each client's file merged with the results
it checked out at its start. A run queued behind another checked out main before that one
published, so copying its files over would put back the older readings of every probe it did not
ask. So only the rows it asked (and its session row) replace rows in the current file; a run that
asks every probe replaces the file.

usage: merge_readings.py <artifact dir> <results dir>   (CAPABILITY_PROBES from the environment)
"""

from __future__ import annotations

import glob
import json
import os
import sys


def main(parts: str, results: str) -> None:
    asked = {p.strip() for p in os.environ.get("CAPABILITY_PROBES", "").split(",") if p.strip()}
    os.makedirs(results, exist_ok=True)
    for src in sorted(glob.glob(os.path.join(parts, "*.json"))):
        dst = os.path.join(results, os.path.basename(src))
        with open(src, encoding="utf-8") as handle:
            fresh = json.load(handle)
        if not asked or "rows" not in fresh or not os.path.exists(dst):
            merged = fresh
        else:
            with open(dst, encoding="utf-8") as handle:
                current = json.load(handle)
            keep = asked | {"session"}
            new = {row["key"]: row for row in fresh["rows"] if row.get("key") in keep}
            rows = [new.pop(row["key"], row) for row in current.get("rows", [])]
            merged = {**fresh, "rows": rows + list(new.values())}
        with open(dst, "w", encoding="utf-8") as handle:
            json.dump(merged, handle, indent=1, default=str)
        how = f"merged {len(asked)} probe(s)" if asked else "replaced"
        print(f"{os.path.basename(src)}: {how}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
