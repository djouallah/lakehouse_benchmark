"""Local reader diagnostic, not a Delta writer or a OneLake capability score.

Iceblood v0.1.4 documents neither Delta nor a Delta table function. Try two
candidate SQL spellings against the table root, never a list of Parquet files.
"""

import json
import os
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

from delta_probe import NEW_ROWS, SEED, one_line
from harness import BROKEN, Broken, NoOp, Refused, Report


def fixture(root):
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    for rows in (SEED, NEW_ROWS):
        data = pa.table({"id": [i for i, _ in rows], "v": [v for _, v in rows]})
        write_deltalake(str(root), data, mode="overwrite")

    commit = root / "_delta_log" / "00000000000000000001.json"
    actions = [json.loads(line) for line in commit.read_text(encoding="utf-8").splitlines()]
    removed = [root / a["remove"]["path"] for a in actions if "remove" in a]
    if not removed or not all(path.is_file() for path in removed):
        raise Broken("Expected removed data files still on disk")
    current = DeltaTable(str(root)).to_pyarrow_table().to_pylist()
    if sorted((row["id"], row["v"]) for row in current) != NEW_ROWS:
        raise Broken("delta-rs did not see the expected replacement rows")
    print(f"Delta v1: {len(removed)} removed file(s) still present; active rows: {NEW_ROWS}")


def read_snapshot(conn, root, function):
    import iceblood

    path = root.as_posix().replace("'", "''")
    try:
        rows = conn.sql(f"SELECT id, v FROM {function}('{path}') ORDER BY id").fetchall()
    except (iceblood.ProgrammingError, iceblood.NotSupportedError) as exc:
        raise Refused(one_line(exc)) from exc
    except iceblood.Error as exc:
        raise Broken(one_line(exc)) from exc
    if rows != NEW_ROWS:
        raise NoOp(f"Expected only {NEW_ROWS}, got {rows}")
    return f"Read the active snapshot: {rows}"


def main():
    import iceblood

    release = version("iceblood")
    print(f"Iceblood {release} — local Delta read diagnostic")
    report = Report()
    with TemporaryDirectory(dir=".") as work, iceblood.connect() as conn:
        root = Path(work).resolve() / "table"
        fixture(root)
        if conn.sql("SELECT 1").fetchall() != [(1,)]:
            raise Broken("Iceblood session check failed")

        def delta_scan():
            return read_snapshot(conn, root, "delta_scan")

        def read_delta():
            return read_snapshot(conn, root, "read_delta")

        for probe in (delta_scan, read_delta):
            report.run("Delta read", f"{probe.__name__}: latest snapshot after overwrite?", probe)

    report.save("iceblood", release)
    if summary := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as out:
            print(f"### Iceblood {release}: local Delta diagnostic\n", file=out)
            print(*report.markdown(), sep="\n", file=out)
    return int(bool(report.tally()[BROKEN]))


if __name__ == "__main__":
    raise SystemExit(main())
