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


def _prefer_prior_over_skip(fresh_rows: list[dict], prior_rows: list[dict]) -> list[dict]:
    """A skipped probe never asked the engine (e.g. an aged fixture <24h old), so keep any
    previous real reading instead of wiping it back to skipped. The caller passes no prior rows
    of another version: its answer would be published under this version's name."""
    prior = {row["key"]: row for row in prior_rows if row.get("outcome") != "skipped"}
    return [
        prior[row["key"]] if row.get("outcome") == "skipped" and row.get("key") in prior else row
        for row in fresh_rows
    ]


def main(parts: str, results: str) -> None:
    asked = {p.strip() for p in os.environ.get("CAPABILITY_PROBES", "").split(",") if p.strip()}
    os.makedirs(results, exist_ok=True)
    for src in sorted(glob.glob(os.path.join(parts, "*.json"))):
        dst = os.path.join(results, os.path.basename(src))
        with open(src, encoding="utf-8") as handle:
            fresh = json.load(handle)
        if "rows" not in fresh or not os.path.exists(dst):
            merged = fresh
        else:
            with open(dst, encoding="utf-8") as handle:
                current = json.load(handle)
            prior_rows = current.get("rows", [])
            if not asked:
                same = current.get("version") == fresh.get("version")
                rows = _prefer_prior_over_skip(fresh["rows"], prior_rows if same else [])
                merged = {**fresh, "rows": rows}
            else:
                keep = asked | {"session"}
                new = {row["key"]: row for row in fresh["rows"] if row.get("key") in keep}
                rows = [
                    row
                    if row.get("key") not in new
                    or (
                        new[row["key"]].get("outcome") == "skipped"
                        and row.get("outcome") != "skipped"
                    )
                    else new.pop(row["key"])
                    for row in prior_rows
                ]
                for key in list(new):
                    if any(r.get("key") == key for r in prior_rows):
                        new.pop(key)
                merged = {**fresh, "rows": rows + list(new.values())}
        with open(dst, "w", encoding="utf-8") as handle:
            json.dump(merged, handle, indent=1, default=str)
        how = f"merged {len(asked)} probe(s)" if asked else "replaced"
        print(f"{os.path.basename(src)}: {how}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
