"""Read the existing Contoso V2 10M tables. Only the final report leaves the runner."""

import json
import multiprocessing as mp
import os
import signal
import sys
import time
from datetime import date, datetime
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path

from bench import auth, scrub
from bench.config import Config
from sql_probes import CLIENTS, spark_sql

# Contoso V2 10M, verified against djouallah/dax-sql/actions/runs/52146864167.
COUNTS = {
    "sales": 23_719_935,
    "product": 2_517,
    "customer": 1_679_846,
    "store": 74,
    "date": 4_018,
    "currencyexchange": 100_450,
}


def snapshots(folder):
    catalog = auth.catalog(Config.from_env())
    seen = {}
    for name, columns in json.loads((folder / "tables.json").read_text()).items():
        identifier = f"daxconf.sqlbi_10m_iceberg_{name}"
        table = catalog.load_table(identifier)
        missing = set(columns) - {field.name for field in table.schema().fields}
        snapshot = table.current_snapshot()
        if missing or snapshot is None:
            raise ValueError(f"{identifier}: missing columns {missing} or no snapshot")
        seen[name] = snapshot.snapshot_id
    path = folder / "snapshots.json"
    if path.exists() and seen != json.loads(path.read_text()):
        raise ValueError("Contoso snapshots changed during the run")
    path.write_text(json.dumps(seen))
    return seen


def cell(value):
    if isinstance(value, datetime):
        return (
            value.date().isoformat()
            if value.time() == datetime.min.time()
            else value.isoformat(" ")
        )
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def polars_sql(cfg, tables):
    """Match dax-sql's SQLBI host: bind the lazy Iceberg scans, not collected frames."""
    import polars as pl

    ctx = pl.SQLContext()
    catalog = auth.catalog(cfg)
    storage = {"bearer_token": auth.onelake_token()}
    for name in tables:
        scan = pl.scan_iceberg(
            f"daxconf.sqlbi_10m_iceberg_{name}", catalog=catalog, storage_options=storage
        )
        casts = [
            pl.col(col).cast(pl.Datetime("us"))
            for col, dtype in scan.collect_schema().items()
            if dtype == pl.Date
        ]
        ctx.register(name, scan.with_columns(casts) if casts else scan)
    return lambda sql: ctx.execute(sql, eager=True).rows()


def worker(pipe, engine, tables):
    os.setsid()
    try:
        cfg = Config.from_env()
        session = None
        if engine == "gluten":
            from bench.tpch.engines.pyspark_gluten_iceberg import PysparkGlutenIceberg

            session = PysparkGlutenIceberg(cfg)
            session.setup()
            plugins = session.session.sparkContext.getConf().get("spark.plugins")
            if plugins != "org.apache.gluten.GlutenPlugin":
                raise RuntimeError("Gluten plugin not configured")
            execute = spark_sql(session.session, {})
        elif engine == "polars":
            execute = polars_sql(cfg, tables)
        else:
            client = CLIENTS[engine](cfg)
            options = {"namespace": "daxconf"} if engine in ("duckdb", "iceblood") else {}
            execute = client.fresh({}, **options)
            session = getattr(client, "engine", None)
        counts = {}
        for name in tables:
            table = name if engine == "polars" else f"onelake.daxconf.sqlbi_10m_iceberg_{name}"
            counts[name] = execute(f"SELECT count(*) FROM {table}")[0][0]
        pipe.send(counts)
        while (query := pipe.recv()) is not None:
            try:
                start = time.perf_counter()
                rows = execute(query)
                ms = round((time.perf_counter() - start) * 1000, 3)
            except Exception as exc:  # noqa: BLE001 - a refused query is a benchmark outcome
                pipe.send({"status": "error", "reason": scrub.scrub_exc(exc, 240)})
                continue
            pipe.send({"status": "ok", "ms": ms, "data": [[cell(v) for v in r] for r in rows]})
        if session is not None:
            session.close()
    except Exception as exc:
        print(scrub.scrub_exc(exc), file=sys.stderr, flush=True)
        os._exit(1)
    os._exit(0)  # Sail's server threads can outlive the session.


def run(folder, engine):
    tables = snapshots(folder)
    build = version("pyspark" if engine == "gluten" else CLIENTS[engine].packages[0])
    if engine == "iceblood":
        from bench.tpch.engines.iceblood_iceberg import iceblood_version

        build = iceblood_version()
    if engine == "polars":
        from bench.polars_build import polars_version

        build = polars_version()
    results = []
    process = None
    for job in json.loads((folder / f"{engine}.jobs.json").read_text()):
        if "sql" not in job:
            results.append(job)
            continue
        if process is None:
            pipe, child = mp.Pipe()
            process = mp.Process(target=worker, args=(child, engine, tables), daemon=True)
            process.start()
            child.close()
            counts = pipe.recv()
            if counts != COUNTS:
                raise ValueError(f"Unexpected Contoso 10M table counts: {counts}")
        pipe.send(job["sql"])
        if pipe.poll(120):
            result = pipe.recv()
        else:
            # Kill the session including any JVM; restart and warm up before the next query.
            os.killpg(process.pid, signal.SIGKILL)
            process.join()
            pipe.close()
            process = None
            result = {"status": "timeout"}
        print(engine, job["id"], result["status"], result.pop("reason", result.get("ms")))
        results.append({"id": job["id"], **result})
    if process is not None:
        pipe.send(None)
        process.join(30)
        if process.exitcode != 0:
            raise RuntimeError(f"{engine} worker failed to close")
    snapshots(folder)
    output = json.dumps({"version": build, "results": results}, allow_nan=False)
    (folder / f"{engine}.json").write_text(output)


if __name__ == "__main__":
    try:
        run(Path(sys.argv[1]), sys.argv[2])
    except Exception as exc:
        sys.exit(scrub.scrub_exc(exc))
