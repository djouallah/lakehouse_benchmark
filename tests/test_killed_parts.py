"""A runner that dies leaves only its job log: the version comes from there too."""

import importlib.util
from pathlib import Path

from bench.tpch.config import TpchConfig

_SCRIPT = Path(__file__).parents[1] / ".github" / "scripts" / "killed_parts.py"
_spec = importlib.util.spec_from_file_location("killed_parts", _SCRIPT)
killed_parts = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(killed_parts)

T = "2026-10-31T10:39:50.0Z "
LOG = (
    f"{T}polars==2.1.0\n"
    f"{T}polars_iceberg | polars 2.1.0 | SF=300 | namespace CH0300\n"
    f"{T}  setup 2.5s\n"
)
MAIN = f"{T}Collecting polars @ https://x/download/polars-main-c8c0e7a2c4/polars-2.1.0-py3-none-any.whl\n"


def test_a_polars_main_wheel_is_named_main():
    [(_, result)] = killed_parts.parts_from_log(MAIN + LOG, TpchConfig)
    assert result.version == "main c8c0e7a2c4"


def test_a_polars_release_keeps_its_version():
    [(_, result)] = killed_parts.parts_from_log(LOG, TpchConfig)
    assert result.version == "2.1.0"


def test_engines_that_shared_a_runner_are_read_apart():
    """tpch.yml runs them all in one job: each keeps its own queries and version."""
    first = f"{T}chdb==4.6.0\n{T}chdb_iceberg | chDB SF=100 | namespace CH0100\n{T}  setup 1.0s\n"
    first += f"{T}  Q1  cold    3.000s  4 rows\n"
    parts = dict(killed_parts.parts_from_log(first + LOG, TpchConfig))
    assert list(parts) == ["chdb_iceberg", "polars_iceberg"]
    chdb, polars = parts["chdb_iceberg"], parts["polars_iceberg"]
    assert (chdb.version, polars.version) == ("4.6.0", "2.1.0")
    assert [r.query for r in chdb.rows if r.status == "ok"] == [0, 1]
    assert [r.query for r in polars.rows if r.status == "ok"] == [0]


def test_an_engine_that_reported_its_own_error_is_not_called_killed(tmp_path):
    """The artifact unpacks to parts/parts/: missed there, Polars' OneLake timeout was published as
    out of memory (run 52636379268)."""
    (tmp_path / "parts").mkdir()
    (tmp_path / "parts" / "polars_iceberg.json").write_text("{}", encoding="utf-8")
    assert killed_parts.has_part(tmp_path, "polars_iceberg")
    assert not killed_parts.has_part(tmp_path, "pyspark_iceberg")
