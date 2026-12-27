"""What one dbt adapter does beyond `merge`, on Iceberg in OneLake:

    BENCH_ENGINE=duckdb python workload_features.py run <parts dir>
    python workload_features.py publish <parts dir> [--write]

`run` builds dbt_features/ on one of the workload's targets, with the workload's own profile and
sessions (workload_run_engine.py). Each feature runs in two passes and its table is then read
through pyiceberg, not through the adapter. A dbt error or a wrong table is the adapter's answer,
recorded with its reason; `feat_merge`, which every target is known to run, failing means the setup
is broken, and the job fails.

THE FILE NAME MUST NOT START WITH `dbt_` (workload_run_engine.py says why).
"""

from __future__ import annotations

import json
import os
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

from bench import auth, scrub
from bench.report import leak_check
from bench.workload.config import BENCH_ENGINE, ENGINES, WorkloadConfig

sys.path.insert(0, str(Path(__file__).resolve().parent))
from workload_publish import adapter  # noqa: E402
from workload_run_engine import Dbt, start_gluten, start_sail, versions  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
PROJECT = REPO / "dbt_features"
RESULTS = REPO / "results" / "dbt_features"
PAGE_DATA = REPO / "docs" / "data" / "dbt_features.json"
SHARED_MACROS = ("iceberg_adapter_overrides.sql", "gluten_create_table_as.sql")


# --------------------------------------------------------------------------------------------
# what each table must hold after the second pass; an empty string is a pass
# --------------------------------------------------------------------------------------------


def _same(found, expected) -> str:
    return "" if found == expected else f"expected {expected}, the table holds {found}"


def _values(rows: list[dict], *columns: str) -> list[tuple]:
    return sorted(tuple(r.get(c, "no column") for c in columns) for r in rows)


def check_merge(rows: list[dict]) -> str:
    return _same(_values(rows, "id", "v"), [(1, 10), (2, 21), (3, 30)])


def check_snapshot(rows: list[dict]) -> str:
    found = sorted((r["id"], r["v"], r["dbt_valid_to"] is None) for r in rows)
    wrong = _same(found, [(1, "new", True), (1, "old", False), (2, "same", True)])
    return f"(id, v, current): {wrong}" if wrong else ""


def check_microbatch(rows: list[dict]) -> str:
    """The second pass re-ran 2026-01-02 alone."""
    return _same(_values(rows, "id", "v"), [(1, 1), (2, 200), (3, 3)])


def check_append(rows: list[dict]) -> str:
    expected = [(1, 10, 100, None), (2, 21, 200, 5), (3, 30, 300, 5)]
    return _same(_values(rows, "id", "v", "old", "extra"), expected)


def check_sync(rows: list[dict]) -> str:
    if rows and "old" in rows[0]:
        return f"the removed column is still there: {sorted(rows[0])}"
    return _same(_values(rows, "id", "v", "extra"), [(1, 10, None), (2, 21, 5), (3, 30, 5)])


DAYS = (("2026-01-01", "2026-01-04"), ("2026-01-02", "2026-01-03"))
# node: (dbt command, arguments of each pass, check)
NODES = {
    "feat_merge": ("run", ((), ()), check_merge),
    "snap_timestamp": ("snapshot", ((), ()), check_snapshot),
    "snap_check": ("snapshot", ((), ()), check_snapshot),
    "feat_microbatch": (
        "run",
        tuple(("--event-time-start", start, "--event-time-end", end) for start, end in DAYS),
        check_microbatch,
    ),
    "feat_append": ("run", ((), ()), check_append),
    "feat_sync": ("run", ((), ()), check_sync),
}


# --------------------------------------------------------------------------------------------
# run
# --------------------------------------------------------------------------------------------


def one_line(text: object, limit: int = 500) -> str:
    flat = " ".join(scrub.scrub(str(text)).split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def dbt_error(dbt: Dbt, logged: list[str]) -> str:
    """The failed node's message, or dbt's own exception when no node ran. A microbatch model's
    message is only how many batches passed: its reason is in `logged`, dbt's error events."""
    path = PROJECT / "target" / "run_results.json"
    if path.exists():
        for result in json.loads(path.read_text(encoding="utf-8"))["results"]:
            if result["status"] not in ("success", "pass"):
                message = result.get("message") or result["status"]
                if message.startswith("PARTIAL SUCCESS") or message == "ERROR":
                    message = " ".join([message, *dict.fromkeys(logged)])
                return one_line(message)
    return one_line(dbt.last_error or "dbt failed without a message")


def ask(dbt: Dbt, catalog, namespace: str, node: str) -> dict:
    command, passes, check = NODES[node]
    logged: list[str] = []

    def keep_errors(event) -> None:
        if event.info.level == "error" and event.info.msg:
            logged.append(event.info.msg)

    for number, extra in enumerate(passes, 1):
        logged.clear()
        # A dbt that stops before the first node writes none, and the last node's would be read.
        (PROJECT / "target" / "run_results.json").unlink(missing_ok=True)
        given = ("--select", node, "--vars", json.dumps({"pass": number}), *extra)
        ok, _ = dbt.run(command, *given, callbacks=[keep_errors])
        if not ok:
            return {"o": "no", "n": f"pass {number}: {dbt_error(dbt, logged)}"}
    try:
        rows = catalog.load_table((namespace, node)).scan().to_arrow().to_pylist()
    except Exception as exc:  # noqa: BLE001 - dbt said it built the table
        return {"o": "no-op", "n": one_line(f"dbt succeeded, no table: {scrub.scrub_exc(exc)}")}
    if wrong := check(rows):
        return {"o": "no-op", "n": one_line(f"dbt succeeded: {wrong}")}
    return {"o": "supported"}


def drop_all(catalog, namespace: str) -> None:
    if (namespace,) not in catalog.list_namespaces():
        return
    for table in catalog.list_tables(namespace):
        try:
            catalog.purge_table(table)
        except Exception as exc:  # noqa: BLE001 - what is left shows up as a failed pass
            scrub.safe_print(f"  left {'.'.join(table)}: {one_line(scrub.scrub_exc(exc), 160)}")


def prepare_project() -> None:
    shutil.copyfile(REPO / "workload" / "profiles.yml", PROJECT / "profiles.yml")
    shared = PROJECT / "macros" / "shared"
    shared.mkdir(parents=True, exist_ok=True)
    for name in SHARED_MACROS:
        shutil.copyfile(REPO / "workload" / "macros" / name, shared / name)


def run(parts: Path) -> int:
    cfg = WorkloadConfig.from_env()
    engine = cfg.engine
    if engine not in ENGINES:
        raise SystemExit(f"BENCH_ENGINE must be one of {ENGINES}, not {engine!r}")
    parts = parts.resolve()
    parts.mkdir(parents=True, exist_ok=True)
    part = {
        "engine": engine,
        "run": cfg.run_id,
        "url": cfg.run_url,
        "date": datetime.now(UTC).strftime("%Y-%m-%d"),
        "versions": versions(engine),
        "features": {},
    }
    session = None
    namespace = f"dbtf_{engine}"
    try:
        token = auth.onelake_token(fresh=True)
        os.environ.update(cfg.dbt_env(token))
        os.environ.setdefault("DUCKDB_TEMP_DIR", "/tmp/duckdb_spill")
        os.makedirs(os.environ["DUCKDB_TEMP_DIR"], exist_ok=True)
        if engine == "polars":
            os.environ["AZURE_STORAGE_TOKEN"] = token
        if engine == "gluten":
            session = start_gluten(cfg)
        elif engine == "sail":
            session = start_sail(cfg)
        catalog = auth.catalog(cfg)
        drop_all(catalog, namespace)
        prepare_project()
        os.chdir(PROJECT)
        dbt = Dbt(engine)
        for node in NODES:
            got = ask(dbt, catalog, namespace, node)
            scrub.safe_print(f"{engine} {node}: {got['o']} {got.get('n', '')}")
            if node == "feat_merge":
                if got["o"] != "supported":
                    raise RuntimeError(f"the known-good merge failed: {got['n']}")
                continue
            part["features"][node] = got
        drop_all(catalog, namespace)
        return 0
    except Exception as exc:  # noqa: BLE001 - the part is written either way
        part["error"] = one_line(scrub.scrub_exc(exc))
        print(f"::error::{engine}: {part['error']}")
        return 1
    finally:
        out = parts / f"features_{engine}.json"
        text = json.dumps(part, indent=2, ensure_ascii=False)
        out.write_text(scrub.scrub(text) + "\n", encoding="utf-8")
        leak_check([out])
        if session is not None:
            session.close()


# --------------------------------------------------------------------------------------------
# publish
# --------------------------------------------------------------------------------------------


# Why, where the recorded message does not say: (text in the message, node prefix) -> the reason,
# put in front of it. It comes from the reading, so it goes when the answer changes.
REASONS = {
    ("VIEW_NOT_FOUND", "snap_"): (
        "dbt-spark stages a snapshot in a catalog view, and OneLake's Iceberg catalog has no views."
    ),
    ("Failed to create view", "snap_"): (
        "dbt-spark stages a snapshot in a catalog view, and OneLake's Iceberg catalog has no views."
    ),
    ("PARTITION for write", "feat_microbatch"): (
        "dbt-spark sends INSERT OVERWRITE TABLE ... PARTITION (d), which Sail does not support."
    ),
    ("Malformed request", "feat_sync"): (
        "OneLake refuses the run that adds one column and drops another; each alone works."
    ),
    ("the table holds", "feat_sync"): (
        "Removing a column rewrites the table as old rows plus new rows, without matching the "
        "unique key, so an updated key is there twice."
    ),
}


def explained(features: dict) -> dict:
    out = {}
    for node, got in features.items():
        why = [
            reason
            for (text, prefix), reason in REASONS.items()
            if node.startswith(prefix) and text in got.get("n", "")
        ]
        out[node] = {**got, "n": f"{why[0]} {got['n']}"} if why else got
    return out


def page_data(parts: list[dict], previous: dict | None = None) -> dict:
    """One entry per leg, by bench engine id. A leg this run did not finish keeps its answers."""
    legs = {
        BENCH_ENGINE[p["engine"]]: {
            "adapter": adapter(p["versions"]),
            "features": explained(p["features"]),
            "run": p["run"],
            "url": p["url"],
            "date": p["date"],
        }
        for p in parts
        if not p.get("error")
    }
    merged = {**((previous or {}).get("legs") or {}), **legs}
    return {"legs": {k: merged[k] for k in map(BENCH_ENGINE.get, ENGINES) if k in merged}}


def publish(folder: Path, write: bool) -> int:
    parts = [
        json.loads(p.read_text(encoding="utf-8")) for p in sorted(folder.glob("features_*.json"))
    ]
    nodes = [n for n in NODES if n != "feat_merge"]
    mark = {"supported": "yes", "no": "**no**", "no-op": "**wrong**"}
    lines = ["## dbt features, per adapter", "", "| Target | " + " | ".join(nodes) + " |"]
    lines.append("|---|" + "---|" * len(nodes))
    notes = []
    for p in parts:
        got = {n: p["features"].get(n, {}) for n in nodes}
        marks = " | ".join(mark.get(g.get("o"), "?") for g in got.values())
        lines.append(f"| {p['engine']} | {marks} |")
        if p.get("error"):
            notes.append(f"- {p['engine']}: {p['error']}")
        notes += [f"- {p['engine']} {n}: {g['n']}" for n, g in got.items() if g.get("n")]
    text = "\n".join([*lines, "", *notes]) + "\n"
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as handle:
            handle.write(text)
    if write and parts:
        RESULTS.mkdir(parents=True, exist_ok=True)
        record = RESULTS / f"{parts[0]['run']}.json"
        old = json.loads(PAGE_DATA.read_text(encoding="utf-8")) if PAGE_DATA.exists() else None
        for path, payload in ((record, {"legs": parts}), (PAGE_DATA, page_data(parts, old))):
            path.write_text(
                json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
            )
        leak_check([record, PAGE_DATA])
    return 0


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in ("run", "publish"):
        raise SystemExit(__doc__)
    where = Path(sys.argv[2])
    code = run(where) if sys.argv[1] == "run" else publish(where, "--write" in sys.argv)
    sys.stdout.flush()
    sys.stderr.flush()
    # Sail's gRPC server threads are not daemons: a process that returns hangs forever.
    os._exit(code)
