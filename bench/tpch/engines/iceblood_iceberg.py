"""Iceblood's Python package drives one persistent engine process per session."""

from __future__ import annotations

import tempfile
import time
from importlib.metadata import version

from bench import auth
from bench.config import ICEBERG_ENDPOINT, ONELAKE_BLOB, TOKEN_MIN_LIFETIME_SECONDS, Config


def connect(token: str, cache: str | None = None):
    import iceblood

    return iceblood.connect(
        init=False,
        disk_cache=cache,
        env={
            "AZURE_STORAGE_ACCOUNT": "onelake",
            "AZURE_STORAGE_ENDPOINT": f"https://{ONELAKE_BLOB}",
            "AZURE_STORAGE_TOKEN": token,
        },
    )


def attach_sql(cfg: Config) -> str:
    return (
        f"ATTACH '{cfg.warehouse}' AS onelake (TYPE iceberg, "
        f"URI '{ICEBERG_ENDPOINT}', TOKEN getenv('AZURE_STORAGE_TOKEN'))"
    )


class IcebloodIceberg:
    name = "iceblood_iceberg"

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._conn = None
        self._cache = None
        self._expires = float("inf")

    @property
    def version(self) -> str:
        return version("iceblood")

    def _attach(self, fresh: bool) -> None:
        token = auth.onelake_token(fresh=fresh)
        self._expires = auth.token_expires_on()
        self._conn = connect(token, self._cache.name)
        self._conn.sql(attach_sql(self.cfg))
        self._conn.sql(f'USE onelake."{self.cfg.schema}"')

    def setup(self) -> None:
        self._cache = tempfile.TemporaryDirectory(prefix="iceblood-")
        self._attach(fresh=False)

    def refresh(self) -> None:
        if self._expires - time.time() < TOKEN_MIN_LIFETIME_SECONDS:
            self._conn.close()
            self._attach(fresh=True)

    def execute(self, sql: str) -> int:
        return len(self._conn.sql(sql).fetchall())

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
        if self._cache is not None:
            self._cache.cleanup()
            self._cache = None
