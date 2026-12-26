import importlib
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / ".github" / "scripts" / "capability"))
diagnostic = importlib.import_module("iceblood_delta_read")


def test_overwrite_distinguishes_parquet_glob_from_delta_snapshot():
    pytest.importorskip("deltalake")
    import pyarrow.parquet as parquet

    with TemporaryDirectory(dir=".") as work:
        root = Path(work).resolve() / "table"
        diagnostic.fixture(root)
        physical = parquet.read_table(list(root.glob("*.parquet"))).to_pylist()
        assert sorted((row["id"], row["v"]) for row in physical) == (
            diagnostic.SEED + diagnostic.NEW_ROWS
        )


def test_only_active_rows_pass_and_engine_failures_are_not_refusals(monkeypatch):
    api = SimpleNamespace(ProgrammingError=SyntaxError, NotSupportedError=NotImplementedError)
    api.Error = RuntimeError
    monkeypatch.setitem(sys.modules, "iceblood", api)
    conn = Mock()
    root = Path("fixture")
    result = conn.sql.return_value
    result.fetchall.return_value = diagnostic.SEED + diagnostic.NEW_ROWS
    with pytest.raises(diagnostic.NoOp):
        diagnostic.read_snapshot(conn, root, "delta_scan")
    conn.sql.assert_called_once_with("SELECT id, v FROM delta_scan('fixture') ORDER BY id")
    result.fetchall.return_value = diagnostic.NEW_ROWS
    diagnostic.read_snapshot(conn, root, "delta_scan")
    conn.sql.side_effect = SyntaxError("unknown function")
    with pytest.raises(diagnostic.Refused, match="unknown function"):
        diagnostic.read_snapshot(conn, root, "read_delta")
    conn.sql.side_effect = RuntimeError("engine stopped")
    with pytest.raises(diagnostic.Broken, match="engine stopped"):
        diagnostic.read_snapshot(conn, root, "read_delta")
