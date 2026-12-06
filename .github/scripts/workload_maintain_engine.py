"""Table maintenance for ONE workload leg, on that leg's own engine:
`python workload_maintain_engine.py <parts dir>`.

The engine is BENCH_ENGINE. An Iceberg leg (polars, gluten, trino, sail) gets three steps on each
of its dbt_<engine>_{landing,mart} tables, each a `dbt run-operation maintain_table`
(workload/macros/maintain_table.sql), the SQL a user of that engine would write:

    1. compact: data files to 128 MiB;
    2. expire: snapshots older than EXPIRE_OLDER_THAN_DAYS, the current one kept;
    3. orphans: files no snapshot references, older than ORPHAN_OLDER_THAN_DAYS.

A Delta leg (duckrun, polars_delta) is maintained by deltalake, the library it writes with:
optimize.compact to 128 MiB, then vacuum of files no version within ORPHAN_OLDER_THAN_DAYS needs.
The DuckDB leg is not here: duckdb-iceberg can't delete orphan files on Azure
(duckdb/duckdb-iceberg#1842), so iceberg-go maintains it (.github/scripts/maintain).

One step at a time, so a step the engine refuses is recorded with its error and the next still
runs. What each step did is counted from the catalog or the Delta log and from the storage (the
files under the table's location), before and after it -- never from what the engine returns. A
file under a hidden path (_delta_log/, OneLake's Delta view of the table) that disappears is
recorded as `hidden_deleted`.

Writes parts/maintenance_<engine>.json in table_maintenance.yml's record shape;
workload_maintain.py merge joins the legs' parts into one record.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))

from workload_run_engine import PROJECT, Dbt, start_gluten, start_sail, versions  # noqa: E402

from bench import auth, onelake, scrub  # noqa: E402
from bench.report import leak_check  # noqa: E402
from bench.workload.config import DELTA_ENGINES, ICEBERG_ENGINES, WorkloadConfig  # noqa: E402

# The legs this runs: every Iceberg leg but DuckDB's (iceberg-go), and the Delta legs.
LEGS = tuple(e for e in ICEBERG_ENGINES if e != "duckdb") + tuple(DELTA_ENGINES)
# dbt's own scratch relations (Spark's <model>__stage_<id>, Trino's <model>__dbt_tmp_<id>).
SCRATCH = ("__stage", "__dbt_tmp")
TARGET_MB = 128
EXPIRE_DAYS = float(os.environ.get("EXPIRE_OLDER_THAN_DAYS") or 1)
# A file younger than this may belong to a commit in flight, so it is never a candidate.
ORPHAN_DAYS = float(os.environ.get("ORPHAN_OLDER_THAN_DAYS") or 3)
# Stop starting new tables past this much wall clock, so the leg reports what it did.
BUDGET_MINUTES = float(os.environ.get("MAINTAIN_BUDGET_MINUTES") or 25)


def oneline(text: str, limit: int = 600) -> str:
    """One line of an error: no terminal colours, no dbt's "[ERROR]: Encountered an error while
    running operation:" in front of the engine's own words."""
    text = re.sub(r"\[[0-9;]*m", "", scrub.scrub(str(text)))
    text = re.sub(
        r"^\[ERROR\]:?\s*Encountered an error while running operation:\s*", "", text.strip()
    )
    text = " ".join(text.split())
    return text if len(text) <= limit else text[:limit] + "..."


def state(tbl) -> tuple[dict, dict[str, int]]:
    """What the current snapshot holds, from its manifests, and its data files (path -> bytes).

    rows: the live rows, the data files' rows less the rows their position deletes remove (one
    row per entry of a delete file). A compaction that applies the deletes keeps `rows` and drops
    `delete_files` to 0; Trino's merges write such deletes (fct_summary: 4 files, 353,993 rows)."""
    files: dict[str, int] = {}
    deletes: dict[str, int] = {}
    rows = 0
    if tbl.current_snapshot() is not None:
        for task in tbl.scan().plan_files():
            files[task.file.file_path] = task.file.file_size_in_bytes
            rows += task.file.record_count
            deletes.update({d.file_path: d.record_count for d in task.delete_files})
    return {
        "snapshots": len(tbl.metadata.snapshots),
        "data_files": len(files),
        "delete_files": len(deletes),
        "bytes": sum(files.values()),
        "rows": rows - sum(deletes.values()),
    }, files


def stored(location: str) -> dict[str, int]:
    """Every file under the table's location in the storage (path -> bytes)."""
    url = urlparse(location)
    container = url.netloc.split("@", 1)[0]
    root = url.path.strip("/")
    fs = onelake.service_client().get_file_system_client(container)
    return {
        p.name[len(root) :].lstrip("/"): p.content_length or 0
        for p in fs.get_paths(path=root, recursive=True)
        if not p.is_directory
    }


def hidden(path: str) -> bool:
    return any(seg.startswith(("_", ".")) for seg in path.split("/"))


def polars_sql(schema: str, table: str, step: str, older_than: str) -> str:
    """workload/macros/maintain_table.sql's polars__maintenance_sql, for the dbt-polars#79
    workaround. Remove with it."""
    name = f"'{schema}.{table}'"
    if step == "compact":
        return (
            f"CALL onelake.system.rewrite_data_files(table => {name}, "
            f"options => map('target-file-size-bytes', '{TARGET_MB * 2**20}'))"
        )
    if step == "expire":
        return (
            f"CALL onelake.system.expire_snapshots(table => {name}, "
            f"older_than => TIMESTAMP '{older_than}', retain_last => 1)"
        )
    return (
        f"CALL onelake.system.remove_orphan_files(table => {name}, "
        f"older_than => TIMESTAMP '{older_than}')"
    )


class Leg:
    def __init__(self, engine: str, cfg: WorkloadConfig):
        self.engine = engine
        self.cfg = cfg
        self.dbt = Dbt(engine)
        self.catalog = auth.catalog(cfg)
        self.errors: list[str] = []
        self.polars = None
        if engine == "polars":
            # WORKAROUND, remove when datamindedbe/dbt-polars#79 is fixed: dbt-polars runs SQL in a
            # SQLContext without the profile's Iceberg catalog registered, so Polars refuses CALL
            # from `dbt run-operation`. Until then the same procedures go through Polars' SQL with
            # the catalog registered (polars_sql, the macro's polars__maintenance_sql).
            import polars as pl

            self.polars = pl.SQLContext().register_catalog(
                "onelake", self.catalog, storage_options={"bearer_token": auth.onelake_token()}
            )

    def _keep_errors(self, event) -> None:
        if event.info.level == "error" and event.info.msg:
            self.errors.append(event.info.msg)

    def step(self, schema: str, table: str, step: str, older_than_days: float = 0) -> str | None:
        """One maintenance step through dbt; the engine's error, or None."""
        cutoff = datetime.now(UTC) - timedelta(days=older_than_days)
        if self.polars is not None:  # dbt-polars#79 workaround, see __init__
            statement = polars_sql(schema, table, step, cutoff.strftime("%Y-%m-%d %H:%M:%S"))
            scrub.safe_print(f"  > {statement}")
            try:
                self.polars.execute(statement, eager=True)
            except Exception as exc:  # noqa: BLE001 - Polars' refusal is the answer
                return oneline(f"{type(exc).__name__}: {scrub.scrub_exc(exc)}")
            return None
        args = {
            "schema": schema,
            "table": table,
            "step": step,
            "older_than": cutoff.strftime("%Y-%m-%d %H:%M:%S"),
            "retention": f"{older_than_days:g}d",
        }
        self.errors.clear()
        ok, _ = self.dbt.run(
            "run-operation",
            "maintain_table",
            "--args",
            json.dumps(args),
            callbacks=[self._keep_errors],
        )
        if ok:
            return None
        return oneline(" | ".join(self.errors) or self.dbt.last_error or "dbt run-operation failed")

    def load(self, ident: str):
        return self.catalog.load_table(ident)

    def tables(self) -> list[tuple[str, str]]:
        return tables(self.catalog, self.engine)

    def maintain(self, schema: str, table: str) -> dict:
        ident = f"{schema}.{table}"
        entry: dict = {"engine": self.engine, "table": ident}
        error: dict[str, str] = {}

        def fail(step: str, message: str) -> None:
            error[step] = message
            scrub.safe_print(f"  {step}: {message}")

        try:
            tbl = self.load(ident)
            entry["before"], files = state(tbl)
        except Exception as exc:  # noqa: BLE001 - recorded, the next table still runs
            fail("load", oneline(scrub.scrub_exc(exc)))
            entry["error"] = error
            return entry

        # 1. compact: the data files the step took out and the ones it wrote.
        if message := self.step(schema, table, "compact"):
            fail("compact", message)
        tbl = self.load(ident)
        _, after = state(tbl)
        gone = set(files) - set(after)
        entry["compact"] = {
            "rewritten": len(gone),
            "added": len(set(after) - set(files)),
            "rewritten_bytes": sum(files[p] for p in gone),
        }
        scrub.safe_print(f"  compact: {len(gone)} -> {entry['compact']['added']} files")

        # 2. expire: snapshots in the history before and after.
        before = len(tbl.metadata.snapshots)
        if message := self.step(schema, table, "expire", EXPIRE_DAYS):
            fail("expired", message)
        tbl = self.load(ident)
        entry["expired"] = max(0, before - len(tbl.metadata.snapshots))
        scrub.safe_print(f"  expired: {entry['expired']} snapshots")

        # 3. orphans: the files under the table's location before and after.
        try:
            listed = stored(tbl.metadata.location)
        except Exception as exc:  # noqa: BLE001
            fail("orphans", "listing the table's files: " + oneline(scrub.scrub_exc(exc)))
            listed = None
        if message := self.step(schema, table, "orphans", ORPHAN_DAYS):
            fail("orphans", message)
        if listed is not None:
            try:
                now = stored(tbl.metadata.location)
                deleted = set(listed) - set(now)
                entry["orphans"] = {
                    "deleted": len(deleted),
                    "failed": 0,
                    "bytes": sum(listed[p] for p in deleted),
                }
                lost = sorted(p for p in deleted if hidden(p))
                if lost:
                    entry["orphans"]["hidden_deleted"] = len(lost)
                    entry["orphans"]["hidden_deleted_examples"] = lost[:3]
                scrub.safe_print(f"  orphans: {len(deleted)} deleted, {len(lost)} hidden")
            except Exception as exc:  # noqa: BLE001
                fail("orphans", "listing the table's files: " + oneline(scrub.scrub_exc(exc)))

        try:
            entry["after"], _ = state(self.load(ident))
            scrub.safe_print(
                f"  now: {entry['after']['data_files']} data files, "
                f"{entry['after']['snapshots']} snapshots"
            )
        except Exception as exc:  # noqa: BLE001
            fail("after", oneline(scrub.scrub_exc(exc)))
        if error:
            entry["error"] = error
        return entry


# Vacuum deletes what the Delta log does not reference; OneLake may keep its own files in a Delta
# table's folder (an Iceberg view's metadata/). Only these are ever data files of the table.
DATA_FILE = re.compile(r"\.parquet$")


class DeltaLeg:
    """A Delta leg's tables, maintained by deltalake: Tables/dbt_<engine>_{landing,mart}/<model>."""

    def __init__(self, engine: str, cfg: WorkloadConfig):
        self.engine = engine
        self.cfg = cfg
        self.storage = {
            "bearer_token": auth.onelake_token(),
            "use_fabric_endpoint": "true",
        }

    def tables(self) -> list[tuple[str, str]]:
        fs = onelake.file_system(self.cfg)
        out = []
        for layer in ("landing", "mart"):
            schema = f"dbt_{self.engine}_{layer}"
            root = f"{self.cfg.lakehouse_id}/Tables/{schema}"
            try:
                names = [
                    p.name.rsplit("/", 1)[-1]
                    for p in fs.get_paths(path=root, recursive=False)
                    if p.is_directory
                ]
            except Exception as exc:  # noqa: BLE001 - a layer not built yet
                scrub.safe_print(f"  {schema}: {oneline(scrub.scrub_exc(exc), 200)}")
                continue
            out += [(schema, n) for n in sorted(names) if not any(s in n for s in SCRATCH)]
        return out

    def _uri(self, schema: str, table: str) -> str:
        return f"{self.cfg.tables_abfss}/{schema}/{table}"

    def _state(self, dt) -> tuple[dict, dict[str, int]]:
        import pyarrow as pa

        actions = pa.table(dt.get_add_actions(flatten=True)).to_pydict()
        files = dict(zip(actions["path"], actions["size_bytes"], strict=True))
        return {
            "snapshots": sum(1 for _ in dt.history()),  # a generator from deltalake 1.7.0
            "data_files": len(files),
            "delete_files": 0,
            "bytes": sum(files.values()),
            "rows": sum(actions.get("num_records") or [0]),
        }, files

    def maintain(self, schema: str, table: str) -> dict:
        from deltalake import DeltaTable

        uri = self._uri(schema, table)
        entry: dict = {"engine": self.engine, "table": f"{schema}.{table}"}
        error: dict[str, str] = {}

        def fail(step: str, message: str) -> None:
            error[step] = message
            scrub.safe_print(f"  {step}: {message}")

        def load():
            return DeltaTable(uri, storage_options=self.storage)

        try:
            dt = load()
            entry["before"], files = self._state(dt)
        except Exception as exc:  # noqa: BLE001
            fail("load", oneline(scrub.scrub_exc(exc)))
            entry["error"] = error
            return entry

        # 1. compact: the files the log took out and the ones it added.
        try:
            dt.optimize.compact(target_size=TARGET_MB * 2**20)
        except Exception as exc:  # noqa: BLE001
            fail("compact", oneline(f"{type(exc).__name__}: {scrub.scrub_exc(exc)}"))
        dt = load()
        _, after = self._state(dt)
        gone = set(files) - set(after)
        entry["compact"] = {
            "rewritten": len(gone),
            "added": len(set(after) - set(files)),
            "rewritten_bytes": sum(files[p] for p in gone),
        }
        scrub.safe_print(f"  compact: {len(gone)} -> {entry['compact']['added']} files")

        # 2. vacuum: files no version within the retention needs, counted from the storage. A dry
        # run first: anything it would delete that is not a data file stops it.
        try:
            hours = int(ORPHAN_DAYS * 24)
            would = dt.vacuum(retention_hours=hours, enforce_retention_duration=False, dry_run=True)
            foreign = [p for p in would if not DATA_FILE.search(p)]
            if foreign:
                fail(
                    "orphans",
                    f"vacuum not run: it would delete {len(foreign)} non-data "
                    f"file(s), e.g. {', '.join(sorted(foreign)[:3])}",
                )
            else:
                listed = stored(uri)
                dt.vacuum(retention_hours=hours, enforce_retention_duration=False, dry_run=False)
                now = stored(uri)
                deleted = set(listed) - set(now)
                entry["orphans"] = {
                    "deleted": len(deleted),
                    "failed": 0,
                    "bytes": sum(listed[p] for p in deleted),
                }
                lost = sorted(p for p in deleted if hidden(p))
                if lost:
                    entry["orphans"]["hidden_deleted"] = len(lost)
                    entry["orphans"]["hidden_deleted_examples"] = lost[:3]
                scrub.safe_print(f"  vacuum: {len(deleted)} deleted, {len(lost)} hidden")
        except Exception as exc:  # noqa: BLE001
            fail("orphans", oneline(f"{type(exc).__name__}: {scrub.scrub_exc(exc)}"))

        try:
            entry["after"], _ = self._state(load())
        except Exception as exc:  # noqa: BLE001
            fail("after", oneline(scrub.scrub_exc(exc)))
        if error:
            entry["error"] = error
        return entry


def tables(catalog, engine: str) -> list[tuple[str, str]]:
    pattern = re.compile(rf"^dbt_{engine}_(landing|mart)$")
    out = []
    for ns in catalog.list_namespaces():
        schema = ".".join(ns)
        if pattern.match(schema):
            names = [i[-1] for i in catalog.list_tables(schema)]
            out += [(schema, n) for n in sorted(names) if not any(s in n for s in SCRATCH)]
    return out


def start_trino(cfg: WorkloadConfig, token: str) -> str:
    """bench's Trino container with the OneLake catalog, its procedures' minimum retention at the
    job's ages: Trino refuses anything under 7 days by default."""
    from bench import trino

    trino.start()
    conn = trino.connect()
    try:
        trino.attach(
            conn,
            cfg,
            token,
            extra={
                "iceberg.expire-snapshots.min-retention": f"{EXPIRE_DAYS:g}d",
                "iceberg.remove-orphan-files.min-retention": f"{ORPHAN_DAYS:g}d",
            },
        )
        return f"{trino.version(conn)} ({trino.IMAGE})"
    finally:
        conn.close()


def main(parts: Path) -> int:
    cfg = WorkloadConfig.from_env()
    engine = cfg.engine
    if engine not in LEGS:
        raise SystemExit(f"BENCH_ENGINE must be one of {LEGS}, not {engine!r}")
    parts.mkdir(parents=True, exist_ok=True)
    record = {
        "run_id": cfg.run_id,
        "run_url": cfg.run_url,
        "started": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "settings": {
            "target_mb": TARGET_MB,
            "expire_days": EXPIRE_DAYS,
            "orphan_days": ORPHAN_DAYS,
        },
        "versions": {engine: versions(engine)},
        "how": {engine: "deltalake" if engine in DELTA_ENGINES else engine},
        "tables": [],
    }
    out = parts / f"maintenance_{engine}.json"

    def save() -> None:
        out.write_text(scrub.scrub(json.dumps(record, indent=2)) + "\n", encoding="utf-8")

    token = auth.onelake_token(fresh=True)
    os.environ.update(cfg.dbt_env(token))
    os.environ.setdefault("DUCKDB_TEMP_DIR", "/tmp/duckdb_spill")
    os.makedirs(os.environ["DUCKDB_TEMP_DIR"], exist_ok=True)
    if engine == "polars":
        os.environ["AZURE_STORAGE_TOKEN"] = token

    spark = None
    try:
        if engine == "gluten":
            spark = start_gluten(cfg)
            record["versions"][engine]["spark"] = spark.version
        if engine == "sail":
            spark = start_sail(cfg)
        if engine == "trino":
            record["versions"][engine]["trino-server"] = start_trino(cfg, token)
        os.chdir(PROJECT)
        leg = DeltaLeg(engine, cfg) if engine in DELTA_ENGINES else Leg(engine, cfg)
        todo = leg.tables()
        scrub.safe_print(
            f"{engine}: {len(todo)} table(s): compact to {TARGET_MB} MiB, expire snapshots older "
            f"than {EXPIRE_DAYS:g}d, orphan files older than {ORPHAN_DAYS:g}d; "
            f"budget {BUDGET_MINUTES:g} min"
        )
        t_start = time.monotonic()
        for i, (schema, table) in enumerate(todo, 1):
            if (time.monotonic() - t_start) / 60 >= BUDGET_MINUTES:
                record["tables"].append(
                    {
                        "engine": engine,
                        "table": f"{schema}.{table}",
                        "skipped": f"not attempted ({BUDGET_MINUTES:g} min budget spent)",
                    }
                )
                continue
            scrub.safe_print(f"[{i}/{len(todo)}] {schema}.{table} ...")
            t0 = time.monotonic()
            entry = leg.maintain(schema, table)
            entry["seconds"] = round(time.monotonic() - t0, 3)
            record["tables"].append(entry)
            save()
        attempted = [t for t in record["tables"] if "skipped" not in t]
        return 1 if attempted and all("load" in t.get("error", {}) for t in attempted) else 0
    except Exception as exc:  # noqa: BLE001 - the part is written either way
        record["error"] = scrub.scrub_exc(exc)
        scrub.safe_print(f"::error::{record['error']}")
        return 1
    finally:
        record["finished"] = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        save()
        leak_check([out])
        if spark is not None:
            spark.close()


if __name__ == "__main__":
    rc = main(Path(sys.argv[1] if len(sys.argv) > 1 else "parts").resolve())
    if os.environ.get("BENCH_ENGINE") == "sail":
        # Sail's gRPC server threads are not daemons: a process that returns hangs forever.
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(rc)
    sys.exit(rc)
