"""Credential refresh: a fresh token really is fresh, and Spark restarts only when it must."""

from __future__ import annotations

import importlib
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from bench import auth
from bench.config import TOKEN_MIN_LIFETIME_SECONDS
from bench.tpch.config import ENGINES
from bench.tpch.engines import lakesail_iceberg as sail
from bench.tpch.engines import pyspark_gluten_iceberg as gluten
from bench.tpch.engines import pyspark_iceberg as spark


@pytest.fixture(autouse=True)
def _clean_auth():
    auth.reset()
    yield
    auth.reset()


def _fake_credential(monkeypatch, expires_on):
    """Patch `auth.credential`; record whether the process-wide credential was dropped first."""
    seen = []

    def credential():
        seen.append(auth._credential)
        return SimpleNamespace(
            get_token=lambda scope: SimpleNamespace(token=f"tok{len(seen)}", expires_on=expires_on)
        )

    monkeypatch.setattr(auth, "credential", credential)
    monkeypatch.setattr(auth.scrub, "register", lambda secret: None)
    return seen


def test_a_cached_token_is_reused_until_it_runs_low(monkeypatch):
    _fake_credential(monkeypatch, expires_on=10_000)
    monkeypatch.setattr(auth.time, "time", lambda: 0)
    assert auth.onelake_token() == "tok1"
    assert auth.onelake_token() == "tok1"
    assert auth.token_expires_on() == 10_000


def test_fresh_drops_both_caches(monkeypatch):
    """azure-identity hands the same token back until 5 min out; a new credential does not."""
    seen = _fake_credential(monkeypatch, expires_on=10_000)
    monkeypatch.setattr(auth.time, "time", lambda: 0)
    auth.onelake_token()
    auth._credential = object()  # what credential() would have cached
    assert auth.onelake_token(fresh=True) == "tok2"
    assert seen[-1] is None


def test_token_expiry_is_infinite_before_any_mint():
    assert auth.token_expires_on() == float("inf")


def _spark(monkeypatch, now, expires, cls=spark.PysparkIceberg):
    engine = cls(cfg=None)
    engine._expires = expires
    events = []
    monkeypatch.setattr(spark.time, "time", lambda: now)
    monkeypatch.setattr(engine, "close", lambda: events.append("close"))
    monkeypatch.setattr(spark, "_shutdown_gateway", lambda: events.append("gateway"))
    monkeypatch.setattr(
        spark.auth, "onelake_token", lambda **kw: events.append(("token", kw.get("fresh")))
    )

    def setup():
        events.append("setup")
        engine._expires = now + 3300

    monkeypatch.setattr(engine, "setup", setup)
    return engine, events


@pytest.mark.parametrize("cls", [spark.PysparkIceberg, gluten.PysparkGlutenIceberg])
def test_spark_leaves_a_session_with_time_left_alone(monkeypatch, cls):
    engine, events = _spark(monkeypatch, now=0, expires=TOKEN_MIN_LIFETIME_SECONDS + 60, cls=cls)
    engine.refresh()
    assert events == []


@pytest.mark.parametrize("cls", [spark.PysparkIceberg, gluten.PysparkGlutenIceberg])
def test_spark_restarts_on_fresh_credentials_under_the_margin(monkeypatch, cls):
    engine, events = _spark(monkeypatch, now=0, expires=TOKEN_MIN_LIFETIME_SECONDS - 60, cls=cls)
    engine.refresh()
    assert events == ["close", "gateway", ("token", True), "setup"]
    assert engine._expires == 3300
    engine.refresh()  # the new session has 55 minutes: no second restart
    assert events.count("setup") == 1


def test_gluten_watches_whichever_of_bearer_and_sas_expires_first(monkeypatch):
    engine = gluten.PysparkGlutenIceberg(cfg=SimpleNamespace(workspace_id="w", lakehouse_id="l"))
    monkeypatch.setattr(gluten, "onelake_sas", lambda w, lh, write=False: ("sas", 1_000.0))
    engine._expires = 5_000.0  # the bearer, set by the base setup just before
    engine._storage_conf({}, "onelake.dfs.fabric.microsoft.com")
    assert engine._expires == 1_000.0
    engine._expires = 500.0
    engine._storage_conf({}, "onelake.dfs.fabric.microsoft.com")
    assert engine._expires == 500.0


@pytest.mark.parametrize("name", ENGINES)
def test_every_engine_renews_its_token(name):
    """No engine is left bounded by the hour-long token it was set up with.

    LakeSail had no `refresh`, and TPC-DS SF=60 lost Q32-Q99 to `400 Bad Request` an hour in
    (run 36658601681). One rule for all of them, so the next engine cannot repeat it.
    """
    module = importlib.import_module(f"bench.tpch.engines.{name}")
    classes = [
        c for c in vars(module).values() if isinstance(c, type) and getattr(c, "name", None) == name
    ]
    assert classes, f"{name}: no engine class"
    assert callable(getattr(classes[0], "refresh", None)), f"{name} has no refresh()"


def test_duckdb_re_attaches_the_catalog_with_a_fresh_token(monkeypatch):
    """The storage secret alone is not enough: a table first loaded after the hour is a catalog
    call, and TPC-DS first touches web_page at Q77 (run 37437748581, `Access token validation
    failed`). A new token must reach the ATTACH too -- and nothing is resent while it is unchanged.
    """
    from bench.tpch.engines import duckdb_iceberg

    sent = []
    engine = duckdb_iceberg.DuckDBIceberg(SimpleNamespace(warehouse="ws/lh", schema="DS0100"))
    engine._conn = SimpleNamespace(sql=sent.append)
    engine._token = "old-token"
    monkeypatch.setattr(duckdb_iceberg.auth, "onelake_token", lambda **kw: "old-token")
    engine.refresh()
    assert sent == []

    monkeypatch.setattr(duckdb_iceberg.auth, "onelake_token", lambda **kw: "new-token")
    engine.refresh()
    assert any("CREATE OR REPLACE SECRET" in s and "new-token" in s for s in sent)
    assert any("ATTACH OR REPLACE" in s and "TOKEN 'new-token'" in s for s in sent)


def test_gluten_takes_the_newest_spark41_amd64_snapshot_in_the_nightly_listing():
    """A pinned version froze the bench on 1.8.0-SNAPSHOT for three weeks; the listing decides."""
    listing = (
        "gluten-velox-bundle-spark4.1_2.13-linux_amd64-1.8.0-SNAPSHOT.jar "
        "gluten-velox-bundle-spark4.1_2.13-linux_amd64-1.10.0-SNAPSHOT.jar "
        "gluten-velox-bundle-spark4.1_2.13-linux_amd64-1.9.0-SNAPSHOT.jar "
        "gluten-velox-bundle-spark4.1_2.13-linux_aarch64-2.0.0-SNAPSHOT.jar "
        "gluten-velox-bundle-spark4.2_2.13-linux_amd64-2.0.0-SNAPSHOT.jar"
    )
    assert gluten.gluten_jar_url(listing) == (
        gluten.GLUTEN_NIGHTLY + "gluten-velox-bundle-spark4.1_2.13-linux_amd64-1.10.0-SNAPSHOT.jar"
    )
    with pytest.raises(RuntimeError):
        gluten.gluten_jar_url("no bundles here")


def test_sail_queries_may_run_7200_s_and_the_others_keep_the_900_s_cap():
    from bench.tpch import runner

    assert sail.LakesailIceberg.query_timeout_s == 7200
    assert runner.QUERY_TIMEOUT_S == 900


def _fake_pyspark(monkeypatch, tmp_path):
    pkg = tmp_path / "pyspark"
    (pkg / "jars").mkdir(parents=True)
    (pkg / "jars" / "ivy-2.5.3.jar").write_bytes(b"")
    monkeypatch.setitem(sys.modules, "pyspark", SimpleNamespace(__file__=str(pkg / "__init__.py")))
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))


def test_gluten_fetch_packages_retries_transient_ivy_failure(monkeypatch, tmp_path):
    _fake_pyspark(monkeypatch, tmp_path)
    calls = []
    sleeps = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        if len(calls) == 1:
            return subprocess.CompletedProcess(
                cmd, 1, stdout="Server access error 503\n", stderr=""
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(gluten.subprocess, "run", fake_run)
    monkeypatch.setattr(gluten.time, "sleep", sleeps.append)

    out = gluten.fetch_packages()
    assert out == tmp_path / "gluten-classpath"
    assert len(calls) == len(gluten.PACKAGES.split(",")) + 1
    assert sleeps == [gluten.IVY_BACKOFF_S]
    settings = Path(calls[0][calls[0].index("-settings") + 1]).read_text(encoding="utf-8")
    assert settings.index(gluten.MAVEN_MIRROR) < settings.index("https://repo1.maven.org/maven2/")


def test_gluten_fetch_packages_surfaces_ivy_output_after_retries(monkeypatch, tmp_path):
    _fake_pyspark(monkeypatch, tmp_path)
    sleeps = []
    printed = []

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(
            cmd,
            1,
            stdout=":: problems summary ::\nServer access error at https://repo1.maven.org\n",
            stderr="",
        )

    monkeypatch.setattr(gluten.subprocess, "run", fake_run)
    monkeypatch.setattr(gluten.time, "sleep", sleeps.append)
    monkeypatch.setattr(gluten.scrub, "safe_print", printed.append)

    with pytest.raises(RuntimeError, match="Server access error at https://repo1.maven.org"):
        gluten.fetch_packages()
    assert len(sleeps) == gluten.IVY_ATTEMPTS - 1
    assert any(":: problems summary ::" in msg for msg in printed)
