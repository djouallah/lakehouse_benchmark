"""The files the Hive support probes read, in OneLake under Files/_bench_hive.

One fixture per probe, in a folder of its own, so no engine cache answers for another probe:

    raw/part-<day>-<n>.csv        the data, flat, `id,v`, no header
    raw/decoy.csv                 in the folder, in no manifest and no log
    table/dt=<day>/symlink.txt    Hive's symlink manifest: one absolute URI per line
    log.parquet                   path, dt: one row per data file

A probe of a table over a folder has a folder of its own instead, with nothing else in it:

    folder/part-<day>-<n>.csv             the same data, flat
    folder/dt=<day>/part-<day>-<n>.csv    or in Hive's partition folders

The data is outside the table root and its names do not say `dt=`, so the partition value can only
come from the manifest's folder or from the log. OneLake does not show an engine's requests, so
nothing here can say whether an engine listed a folder: the decoy shows which files it read, and
deleting or corrupting files shows which ones it opens.
"""

from __future__ import annotations

import io
from dataclasses import dataclass, field

from bench import onelake
from bench.config import ONELAKE_BLOB, ONELAKE_DFS, Config

FOLDER = "_bench_hive"
DAYS = ("2026-01-01", "2026-01-02", "2026-01-03")
FILES_PER_DAY = 2
DECOY_ROWS = ((999, 9990),)


@dataclass(frozen=True)
class File:
    leaf: str
    day: str
    rows: tuple[tuple[int, int], ...]


def data_file(day: str, number: int) -> File:
    base = (DAYS.index(day) + 1) * 100 + number * 10
    rows = tuple((base + i, (base + i) * 10) for i in (1, 2))
    return File(f"part-{day}-{number}.csv", day, rows)


def all_files() -> list[File]:
    return [data_file(day, n) for day in DAYS for n in range(1, FILES_PER_DAY + 1)]


def to_csv(rows) -> bytes:
    return "".join(f"{i},{v}\n" for i, v in rows).encode()


@dataclass
class Fixture:
    workspace: str
    relative: str  # the folder, from the workspace's file system
    files: list[File] = field(default_factory=all_files)
    layout: str = "raw"  # where the data files are: raw, folder (flat) or partitioned

    @property
    def uri(self) -> str:
        return f"abfss://{self.workspace}@{ONELAKE_DFS}/{self.relative}"

    @property
    def https(self) -> str:
        return f"https://{ONELAKE_BLOB}/{self.workspace}/{self.relative}"

    @property
    def raw(self) -> str:
        return f"{self.uri}/raw"

    @property
    def folder(self) -> str:
        return f"{self.uri}/folder"

    def path(self, f: File) -> str:
        """The file's path from the workspace's file system."""
        inside = {
            "raw": "raw",
            "folder": "folder",
            "partitioned": f"folder/dt={f.day}",
            "calendar": "folder/" + f.day.replace("-", "/"),
        }
        return f"{self.relative}/{inside[self.layout]}/{f.leaf}"

    @property
    def root(self) -> str:
        return f"{self.uri}/table"

    @property
    def log(self) -> str:
        return f"{self.uri}/log.parquet"

    def of(self, day: str | None) -> list[File]:
        return [f for f in self.files if day in (None, f.day)]

    def rows(self, day: str | None = None) -> list[tuple[int, int]]:
        return sorted(row for f in self.of(day) for row in f.rows)

    def manifest(self, day: str) -> bytes:
        return "".join(f"{self.raw}/{f.leaf}\n" for f in self.of(day)).encode()


def statement_xlsx() -> bytes:
    from openpyxl import Workbook

    book = Workbook()
    sheet = book.active
    sheet.title = "Statement"
    sheet["A1"] = "Opening balance"
    sheet["B1"] = 900
    sheet["A7"] = "Transactions"
    sheet.append(["id", "v"])
    sheet.append([1, 12])
    sheet.append([2, -5])
    stream = io.BytesIO()
    book.save(stream)
    return stream.getvalue()


class Lake:
    """Writes the fixtures and deletes from them, through this repo's own ADLS client."""

    def __init__(self, cfg: Config, run: str):
        self.cfg = cfg
        self.folder = f"{cfg.lakehouse_id}/Files/{FOLDER}/{run}"
        self.fs = onelake.file_system(cfg)

    def put(self, path: str, body: bytes) -> None:
        self.fs.get_file_client(path).upload_data(body, overwrite=True)

    def fixture(self, name: str) -> Fixture:
        import pyarrow as pa
        import pyarrow.parquet as pq

        made = Fixture(self.cfg.workspace_id, f"{self.folder}/{name}")
        for f in made.files:
            self.put(f"{made.relative}/raw/{f.leaf}", to_csv(f.rows))
        self.put(f"{made.relative}/raw/decoy.csv", to_csv(DECOY_ROWS))
        for day in DAYS:
            self.put(f"{made.relative}/table/dt={day}/symlink.txt", made.manifest(day))
        log = {
            "path": [f"{made.raw}/{f.leaf}" for f in made.files],
            "dt": [f.day for f in made.files],
        }
        buffer = io.BytesIO()
        pq.write_table(pa.table(log), buffer)
        self.put(f"{made.relative}/log.parquet", buffer.getvalue())
        return made

    def folder_fixture(self, name: str, partitioned: bool) -> Fixture:
        layout = "partitioned" if partitioned else "folder"
        made = Fixture(self.cfg.workspace_id, f"{self.folder}/{name}", layout=layout)
        for f in made.files:
            self.put(made.path(f), to_csv(f.rows))
        return made

    def calendar_fixture(self, name: str) -> Fixture:
        # Identical basenames in every directory: only the directory encodes the date.
        files = [File("data.csv", day, data_file(day, 1).rows) for day in DAYS]
        made = Fixture(self.cfg.workspace_id, f"{self.folder}/{name}", files, "calendar")
        for f in files:
            self.put(made.path(f), to_csv(f.rows))
        return made

    def parquet_fixture(self, name: str, state: str) -> Fixture:
        import pyarrow as pa
        import pyarrow.parquet as pq

        made = Fixture(self.cfg.workspace_id, f"{self.folder}/{name}")
        for i, part in enumerate(("a", "b", "extra"), 1):
            if part == "extra" and state == "missing":
                continue
            stream = io.BytesIO()
            pq.write_table(pa.table({"id": [i], "v": [10 * i]}), stream)
            bad = part == "extra" and state == "corrupt"
            self.put(f"{made.relative}/{part}.parquet", b"bad" if bad else stream.getvalue())
        return made

    def import_fixture(self, name: str, body: bytes) -> Fixture:
        made = Fixture(self.cfg.workspace_id, f"{self.folder}/import_{name}")
        self.put(f"{made.relative}/{name}", body)
        return made

    def names(self, fixture: Fixture) -> list[str]:
        """The files now in the fixture's folder, by name."""
        paths = self.fs.get_paths(f"{fixture.relative}/folder")
        return sorted(p.name.rsplit("/", 1)[-1] for p in paths if not p.is_directory)

    def add_file(self, fixture: Fixture, day: str) -> File:
        """One more data file, named in its day's manifest."""
        new = data_file(day, len(fixture.of(day)) + 1)
        self.put(fixture.path(new), to_csv(new.rows))
        fixture.files.append(new)
        if fixture.layout != "raw":
            return new
        self.put(f"{fixture.relative}/table/dt={day}/symlink.txt", fixture.manifest(day))
        return new

    def delete(self, fixture: Fixture, files: list[File]) -> None:
        for f in files:
            self.fs.get_file_client(fixture.path(f)).delete_file()

    def corrupt(self, fixture: Fixture, files: list[File]) -> None:
        """The files stay, with a row that is not two whole numbers, then one that is not CSV: a
        quote never closed, over bytes that are not UTF-8, for a client that reads text."""
        for f in files:
            self.put(fixture.path(f), b'not,numbers\n"\xff,')

    def purge(self) -> None:
        self.fs.get_directory_client(self.folder).delete_directory()
