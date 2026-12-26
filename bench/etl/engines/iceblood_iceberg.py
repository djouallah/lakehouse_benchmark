"""Read ragged AEMO files and commit one Iceblood INSERT through OneLake."""

from __future__ import annotations

from bench import auth
from bench.etl import iceberg
from bench.etl.config import TABLE, EtlConfig
from bench.etl.schema import (
    COLUMNS,
    FILTER,
    PAD_COLS,
    TIMESTAMP_FORMAT,
    arrow_schema,
    numeric_columns,
)
from bench.tpch.engines.iceblood_iceberg import IcebloodIceberg as Reader


def csv_source(uris: list[str]) -> str:
    paths = ", ".join("'" + uri.replace("'", "''") + "'" for uri in uris)
    columns = ", ".join(f"'{name}': 'VARCHAR'" for name in (*COLUMNS, *PAD_COLS))
    # Quoted line breaks in the 1,000-file set make mid-file splits ambiguous.
    return (
        f"read_csv([{paths}], header=false, delim=',', auto_detect=false, filename=true, "
        f"parallel=false, null_padding=true, columns={{{columns}}})"
    )


class IcebloodIceberg(Reader):
    cfg: EtlConfig

    @property
    def qualified(self) -> str:
        return f'onelake."{self.cfg.schema}".{TABLE[self.name]}'

    def setup(self) -> None:
        self._catalog = auth.catalog(self.cfg)
        super().setup()

    def load(self, files: list[str]) -> None:
        iceberg.recreate(self._catalog, self.cfg, TABLE[self.name], arrow_schema())
        source = csv_source([f"{self.cfg.csv_abfss}/{name}" for name in files])
        where = " AND ".join(f"{c} = '{v}'" for c, v in FILTER)
        numbers = ", ".join(f"CAST({c} AS DOUBLE)" for c in numeric_columns())
        settled = f"strptime(SETTLEMENTDATE, '{TIMESTAMP_FORMAT}')"
        self._conn.sql(
            f"INSERT INTO {self.qualified} SELECT UNIT, DUID, {numbers}, "
            f"{settled}, filename, CAST(year({settled}) AS INT) FROM {source} WHERE {where}"
        )

    def row_count(self) -> int:
        return int(self._conn.sql(f"SELECT count(*) FROM {self.qualified}").fetchone()[0])

    def layout(self) -> str | None:
        return iceberg.layout(self._catalog.load_table(f"{self.cfg.schema}.{TABLE[self.name]}"))
