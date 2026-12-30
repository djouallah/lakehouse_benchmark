"""Iceblood on Delta tables in OneLake, in SQL.

Iceblood's SQL is DuckDB's (hive_capability_iceblood.py does the same), so it is sent DuckDB's
statements: ATTACH ... (TYPE delta) and the rest. It documents no Delta support; every cell is
its own answer to the statement DuckDB would run.
"""

from __future__ import annotations

import contextlib

from delta_capability_duckdb import DuckdbDelta
from delta_probe import run

from bench import auth
from bench.tpch.engines.iceblood_iceberg import connect, iceblood_version


class IcebloodDelta(DuckdbDelta):
    CLIENT, TITLE, PREFIX = "iceblood", "Iceblood", "ib"

    def start(self) -> str:
        self.conn = connect(auth.onelake_token())
        # DuckDB's default session: without a database, CREATE TABLE has nowhere to go.
        self.conn.execute("ATTACH ':memory:' AS lab")
        self.conn.execute("USE lab")
        with contextlib.suppress(Exception):
            self.conn.execute("SET TimeZone = 'UTC'")
        return iceblood_version()


if __name__ == "__main__":
    run(IcebloodDelta)
