"""The table maintenance record, merged and published:
`workload_maintain.py merge <parts dir> <record>` and
`workload_maintain.py publish <record> [--tests <tests record>] [--write]`.

Each leg maintains its own tables on its own engine (workload_maintain_engine.py, one
parts/maintenance_<engine>.json per leg): per table, before/after counts and each step's result
or its exact error. `merge` joins the legs' parts into one record. workload_test.py runs the dbt
tests on every leg and writes the tests record; it goes into the same files under "tests". This
prints the step summary, and with --write writes results/maintenance/<run_id>.json plus
docs/data/maintenance.json, the In production tab's copy. table_maintenance.yml's commit loop
re-runs it after every reset onto main.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from bench.report import leak_check
from bench.workload.config import BENCH_ENGINE, ENGINES

REPO = Path(__file__).resolve().parents[2]

RESULTS = REPO / "results" / "maintenance"
PAGE_DATA = REPO / "docs" / "data" / "maintenance.json"


def totals(entries: list[dict]) -> dict:
    """One engine's sums over its tables."""

    def total(side: str, field: str):
        values = [t[side][field] for t in entries if t.get(side) and t[side].get(field) is not None]
        return sum(values) if values else None

    return {
        "tables": len(entries),
        "errors": sum("error" in t for t in entries),
        "skipped": sum("skipped" in t for t in entries),
        "files_before": total("before", "data_files"),
        "files_after": total("after", "data_files"),
        "bytes_after": total("after", "bytes"),
        "snapshots_before": total("before", "snapshots"),
        "snapshots_after": total("after", "snapshots"),
        "compacted": sum((t.get("compact") or {}).get("rewritten", 0) for t in entries),
        "compacted_into": sum((t.get("compact") or {}).get("added", 0) for t in entries),
        "compacted_bytes": sum((t.get("compact") or {}).get("rewritten_bytes", 0) for t in entries),
        "expired": sum(t.get("expired") or 0 for t in entries),
        "orphans_deleted": sum((t.get("orphans") or {}).get("deleted", 0) for t in entries),
        "orphans_failed": sum((t.get("orphans") or {}).get("failed", 0) for t in entries),
        "orphan_bytes": sum((t.get("orphans") or {}).get("bytes", 0) for t in entries),
    }


def test_results(tests: dict | None) -> dict:
    """Each leg's daily tests as the page reads them: counts, and the tests that did not pass."""
    if not tests:
        return {}
    return {
        "run_url": tests.get("run_url", ""),
        "finished": tests.get("finished", ""),
        "legs": {
            key: {
                "tests": leg["tests"],
                "tests_ok": leg["tests_ok"],
                "seconds": leg.get("seconds"),
                "not_passed": {
                    n["node"].rsplit(".", 1)[-1]: n["status"]
                    for n in leg.get("nodes", [])
                    if n["status"] not in ("pass", "warn")
                },
                **({"error": leg["error"]} if leg.get("error") else {}),
            }
            for key, leg in tests.get("legs", {}).items()
        },
    }


# Why a leg's tables are maintained by something other than its own engine, or by a build it does
# not run: the upstream issue that, fixed and released, takes it back. Kept in the page data.
MAINTENANCE_ISSUES = {
    "duckdb": ["duckdb/duckdb-iceberg#1842"],
    "polars": ["datamindedbe/dbt-polars#79"],
}

# The package that names each tool's version in a leg's maintenance versions.
TOOL_PACKAGE = {
    "polars": "polars",
    "gluten": "spark",
    "sail": "pysail",
}


def tools(record: dict) -> dict:
    """Per bench engine id: what maintains the leg's tables, its version, and the issues why."""
    out = {}
    for leg, tool in (record.get("how") or {}).items():
        if leg not in BENCH_ENGINE:
            continue
        version = (record.get("versions") or {}).get(leg, {}).get(TOOL_PACKAGE.get(tool, tool), "")
        out[BENCH_ENGINE[leg]] = {
            "tool": tool,
            "version": version,
            "issues": MAINTENANCE_ISSUES.get(leg, []),
        }
    return out


def page_data(record: dict) -> dict:
    """The latest run as the In production tab reads it, keyed by bench engine id."""
    engines = {}
    for engine in ENGINES:
        entries = [t for t in record["tables"] if t["engine"] == engine]
        if entries:
            engines[BENCH_ENGINE[engine]] = {
                "totals": totals(entries),
                "tables": {
                    t["table"]: {k: v for k, v in t.items() if k not in ("engine", "table")}
                    for t in entries
                },
            }
    return {
        "run_id": record["run_id"],
        "run_url": record["run_url"],
        "started": record["started"],
        "finished": record["finished"],
        "settings": record["settings"],
        "versions": record["versions"],
        "tools": tools(record),
        "leg_errors": record.get("leg_errors", {}),
        "engines": engines,
        "tests": test_results(record.get("tests")),
    }


def summary(record: dict) -> str:
    s = record["settings"]
    lines = [
        f"## Table maintenance: compact to {s['target_mb']} MiB, expire > {s['expire_days']:g}d, "
        f"orphans > {s['orphan_days']:g}d",
        "",
        "| table | data files | snapshots | compacted | expired | orphans deleted | s | error |",
        "|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for t in record["tables"]:
        b, a = t.get("before") or {}, t.get("after") or {}
        c, o = t.get("compact") or {}, t.get("orphans") or {}
        err = t.get("skipped") or "; ".join(f"{k}: {v}" for k, v in (t.get("error") or {}).items())
        lines.append(
            f"| `{t['table']}` | {b.get('data_files', '')} → {a.get('data_files', '')} "
            f"| {b.get('snapshots', '')} → {a.get('snapshots', '')} "
            f"| {c.get('rewritten', '')} → {c.get('added', '')} | {t.get('expired', '')} "
            f"| {o.get('deleted', '')} ({o.get('bytes', 0) / 1e9:.2f} GB) | {t.get('seconds', '')} "
            f"| {err.replace('|', '/')} |"
        )
    tests = test_results(record.get("tests")).get("legs", {})
    if tests:
        lines += ["", "| leg | tests passed | s | not passed |", "|---|---:|---:|---|"]
        for key, t in tests.items():
            bad = ", ".join(f"{k} ({v})" for k, v in t["not_passed"].items()) or t.get("error", "")
            lines.append(f"| {key} | {t['tests_ok']}/{t['tests']} | {t['seconds']} | {bad[:300]} |")
    return "\n".join(lines) + "\n"


def merge(parts: Path, record_path: Path) -> int:
    """The legs' parts as one record: their tables, versions and SQL side by side. A leg whose
    part is missing (its runner died) is simply absent."""
    found = sorted(parts.glob("maintenance_*.json"))
    if not found:
        print("no maintenance parts")
        return 1
    legs = [json.loads(p.read_text(encoding="utf-8")) for p in found]
    record = {
        "run_id": legs[0]["run_id"],
        "run_url": legs[0]["run_url"],
        "started": min(leg["started"] for leg in legs),
        "finished": max(leg.get("finished") or leg["started"] for leg in legs),
        "settings": legs[0]["settings"],
        "versions": {k: v for leg in legs for k, v in leg["versions"].items()},
        "how": {k: v for leg in legs for k, v in leg.get("how", {}).items()},
        "tables": [t for leg in legs for t in leg["tables"]],
    }
    errors = {k: leg["error"] for leg in legs if leg.get("error") for k in leg["versions"]}
    if errors:
        record["leg_errors"] = errors
    record_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    print(f"merged {len(found)} leg(s), {len(record['tables'])} table(s) into {record_path}")
    return 0


def keep_other_legs(page: dict) -> dict:
    """A run of some legs updates only those: the page keeps every other leg's last maintenance,
    and the last tests when this run had none. A leg the workload no longer has is dropped."""
    if not PAGE_DATA.exists():
        return page
    old = json.loads(PAGE_DATA.read_text(encoding="utf-8"))
    ran = set(page["engines"])
    current = {BENCH_ENGINE[e] for e in ENGINES}
    for key in ("engines", "tools"):
        kept = {k: v for k, v in (old.get(key) or {}).items() if k in current - ran}
        page[key] = {**kept, **page[key]}
    others = {e for e in ENGINES if BENCH_ENGINE[e] not in ran}
    for key in ("versions", "leg_errors"):
        kept = {k: v for k, v in (old.get(key) or {}).items() if k in others}
        page[key] = {**kept, **page[key]}
    if not page["tests"] and old.get("tests"):
        page["tests"] = old["tests"]
    return page


def publish(record_path: Path, write: bool, tests_path: Path | None = None) -> int:
    record = json.loads(record_path.read_text(encoding="utf-8"))
    if tests_path is not None and tests_path.exists():
        record["tests"] = json.loads(tests_path.read_text(encoding="utf-8"))
    text = summary(record)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(text)
    if write:
        RESULTS.mkdir(parents=True, exist_ok=True)
        out = RESULTS / f"{record['run_id']}.json"
        out.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        page = keep_other_legs(page_data(record))
        PAGE_DATA.write_text(json.dumps(page, indent=2) + "\n", encoding="utf-8")
        leak_check([out, PAGE_DATA])
        print(f"wrote {out.relative_to(REPO)} and {PAGE_DATA.relative_to(REPO)}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "merge":
        sys.exit(merge(Path(sys.argv[2]), Path(sys.argv[3])))
    if len(sys.argv) < 3 or sys.argv[1] != "publish":
        sys.exit(__doc__)
    tests = Path(sys.argv[sys.argv.index("--tests") + 1]) if "--tests" in sys.argv else None
    sys.exit(publish(Path(sys.argv[2]), "--write" in sys.argv, tests))
