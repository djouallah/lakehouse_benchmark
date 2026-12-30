"""What every Hive support probe shares: the probes, their checks, and the run.

Raw CSVs in OneLake, as a named table over a folder (CREATE TABLE with the format and the location),
or read from a list of files instead of a folder. The list comes in two ways, never mixed:

* the SYMLINK MANIFEST, Hive's own (SymlinkTextInputFormat): each partition folder holds a text
  file naming the partition's data files, and the engine follows it by itself;
* a LOG TABLE of file paths, which the statement or the session turns into a list of files.

A client says how it spells each read, as one or more `Plan`s; a probe is a yes when one of them
returns the right rows. When none does, every refusal is quoted. The fixtures and what they can
prove are bench/capability/hive.py's.

    from hive_probe import run
    run(DuckdbHive)
"""

from __future__ import annotations

import os
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

from harness import (
    BROKEN,
    NOOP,
    REFUSED,
    SKIPPED,
    SUPPORTED,
    Broken,
    NoOp,
    Refused,
    Report,
    any_wanted,
    asked,
    read_without_files,
    wanted,
)

from bench import scrub
from bench.capability.delta import keep
from bench.capability.hive import DAYS, FOLDER, Fixture, Lake, statement_xlsx
from bench.config import Config

DAY = DAYS[1]
# A path in an error: it names the workspace, and an engine may cut it short, past the scrubber.
PATH = re.compile(r"\b(?:abfss|https|azblob)://[^\s'\"\]})]*/")


def one_line(text: object, limit: int = 500) -> str:
    flat = PATH.sub("…/", " ".join(scrub.scrub(str(text)).split()))
    flat = re.sub(r"\babfss://\S*", "…", flat)
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def quote(text: str) -> str:
    """`text` as a SQL string literal."""
    return "'" + text.replace("'", "''") + "'"


@dataclass
class Plan:
    """One way to read a fixture. `names` maps id, v, dt and file to the client's expressions.
    `setup` runs once, before any file is spoiled. `query` turns a SELECT list and a WHERE into the
    statements to run, the last of which returns the rows."""

    how: str
    query: Callable[[str, str], list[str]]
    setup: list[str] = field(default_factory=list)
    names: dict[str, str] = field(default_factory=dict)
    table: str = ""  # what it reads FROM

    def statements(self, cols: tuple[str, ...], where: tuple[str, str] | None) -> list[str]:
        name = lambda c: self.names.get(c, c)  # noqa: E731
        clause = f" WHERE {name(where[0])} = {quote(where[1])}" if where else ""
        return self.query(", ".join(name(c) for c in cols), clause)


def source(how: str, text: str, setup=(), names=None) -> Plan:
    """The usual plan: SELECT ... FROM `text`."""
    return Plan(
        how,
        lambda cols, where: [f"SELECT {cols} FROM {text}{where}"],
        list(setup),
        dict(names or {}),
        text,
    )


def typed(cols: tuple[str, ...], rows) -> list[tuple]:
    """Rows as every client agrees on them: whole numbers, days as text, a file by its name."""

    def whole(value) -> int:
        # CLI readers return Excel numbers as text such as "1.0". Never truncate fractions.
        number = Decimal(str(value))
        if not number.is_finite() or number != number.to_integral_value():
            raise ValueError("expected a whole number")
        return int(number)

    read = {
        "id": whole,
        "v": whole,
        "dt": lambda x: str(x)[:10],
        "file": lambda x: str(x).rsplit("/", 1)[-1],
    }
    try:
        return sorted(tuple(read[c](x) for c, x in zip(cols, r, strict=True)) for r in rows)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise NoOp(f"unexpected values {one_line(rows, 200)}: {exc}") from None


def all_failed(failed: list[tuple[str, Exception]]) -> Exception:
    """One verdict for a probe whose every plan failed, quoting each."""
    kinds = {type(exc) for _, exc in failed}
    kind = next(k for k in (Broken, NoOp, Refused) if k in kinds)
    return kind("; ".join(f"{how}: {one_line(exc, 300)}" for how, exc in failed))


def first_that_works(plans: list[Plan], ask: Callable[[Plan], str]) -> str:
    """The first plan `ask` accepts, or every plan's own reason."""
    failed: list[tuple[str, Exception]] = []
    for plan in plans:
        try:
            return f"{plan.how}: {ask(plan)}"
        except (Refused, NoOp, Broken) as exc:
            print(f"       {plan.how}: {type(exc).__name__}: {one_line(exc)}", flush=True)
            failed.append((plan.how, exc))
    raise all_failed(failed)


class HiveProbe:
    CLIENT = TITLE = ""
    # How a file that must not be opened is spoiled. "corrupt" by default: an engine may check that
    # every listed file exists without opening it, or skip a missing one. "delete" for a client
    # that reads text leniently, so a bad row is no error.
    SPOIL = "corrupt"

    def __init__(self, cfg: Config):
        self.cfg = cfg
        # The paths are in every error an engine raises, and the readings are published.
        scrub.register(cfg.workspace_id)
        scrub.register(cfg.lakehouse_id)
        self.report = Report(reason=lambda exc: one_line(scrub.scrub_exc(exc, 2000)))
        self.run = "{}_{}_{}".format(
            self.CLIENT,
            os.environ.get("GITHUB_RUN_ID", "local"),
            os.environ.get("GITHUB_RUN_ATTEMPT", "1"),
        )
        self.lake = Lake(cfg, self.run)
        self.version = "no session"
        self._names = 0

    # == what a client provides ================================================================

    def start(self) -> str:
        """Start the engine; its version."""
        raise NotImplementedError

    def execute(self, statement: str) -> list[tuple]:
        raise NotImplementedError

    def close(self) -> None:
        pass

    def list_plans(self, fx: Fixture, leaves: list[str]) -> list[Plan]:
        """Read exactly these files of the raw folder, named in the statement."""
        raise NotImplementedError

    def statement_plans(self, fx: Fixture, day: str | None) -> list[Plan]:
        """Read the files the log names (for `day`), the log read inside the same statement."""
        raise NotImplementedError

    def session_plans(self, fx: Fixture, day: str | None) -> list[Plan]:
        """The same in several statements, SQL alone: nothing passes through the client."""
        raise NotImplementedError

    def parquet_plans(self, fx: Fixture, leaves: list[str]) -> list[Plan]:
        files = ", ".join(quote(f"{fx.uri}/{leaf}") for leaf in leaves)
        return [
            source("default", f"read_parquet([{files}])"),
            source("allow_empty", f"read_parquet([{files}], allow_empty => true)"),
            source("ignore_missing", f"read_parquet([{files}], ignore_missing => true)"),
        ]

    def calendar_plans(self, fx: Fixture) -> list[Plan]:
        raise NotImplementedError

    def import_plans(self, fx: Fixture, name: str) -> list[Plan]:
        path = quote(f"{fx.uri}/{name}")
        if name == "statement.xlsx":
            return [source("read_xlsx", f"read_xlsx({path}, range => 'A8:B10', header => true)")]
        if name == "items.xml":
            return [source("read_xml", f"read_xml({path}, row_tag => 'item')")]
        raise NotImplementedError(name)

    def manifest_plans(self, fx: Fixture) -> list[Plan]:
        """Read table/ through its manifests: Hive's own DDL, whatever the engine."""
        t = self.unique("symlink")
        parts = " ".join(f"PARTITION (dt = '{d}') LOCATION '{fx.root}/dt={d}'" for d in DAYS)
        return [
            source(
                "Hive DDL",
                t,
                setup=[
                    f"CREATE EXTERNAL TABLE {t} (id BIGINT, v BIGINT) "
                    "PARTITIONED BY (dt STRING) "
                    "ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' "
                    "STORED AS INPUTFORMAT 'org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat' "
                    "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat' "
                    f"LOCATION '{fx.root}'",
                    f"ALTER TABLE {t} ADD {parts}",
                ],
            )
        ]

    def table_plans(self, fx: Fixture, partitioned: bool) -> list[Plan]:
        """A named table over folder/, in the two spellings any engine may take: DuckDB's glue
        extension's and Hive's."""
        glue, hive = self.unique("folder"), self.unique("folder")
        parts = " ".join(f"PARTITION (dt = '{d}') LOCATION '{fx.folder}/dt={d}'" for d in DAYS)
        return [
            source(
                "CREATE TABLE ... WITH (format, location)",
                glue,
                [
                    f"CREATE TABLE {glue} (id BIGINT, v BIGINT"
                    + (", dt VARCHAR) PARTITIONED BY (dt)" if partitioned else ")")
                    + f" WITH (format = 'csv', location = '{fx.folder}')"
                ],
            ),
            source(
                "CREATE EXTERNAL TABLE, Hive DDL",
                hive,
                [
                    f"CREATE EXTERNAL TABLE {hive} (id BIGINT, v BIGINT)"
                    + (" PARTITIONED BY (dt STRING)" if partitioned else "")
                    + " ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE"
                    + f" LOCATION '{fx.folder}'",
                    *([f"ALTER TABLE {hive} ADD {parts}"] if partitioned else []),
                ],
            ),
        ]

    # == helpers ===============================================================================

    def unique(self, what: str) -> str:
        self._names += 1
        return f"{what}_{self._names}"

    def sql(self, statement: str) -> list[tuple]:
        print(f"       > {one_line(statement, 400)}", flush=True)
        try:
            return [tuple(row) for row in self.execute(statement)]
        except Exception as exc:  # noqa: BLE001 - every engine error is an answer
            raise Refused(one_line(f"{type(exc).__name__}: {scrub.scrub_exc(exc, 2000)}")) from None

    def prepare(self, plan: Plan) -> None:
        for statement in plan.setup:
            self.sql(statement)

    def raw_rows(self, plan: Plan, cols, where=None) -> list[tuple]:
        rows: list[tuple] = []
        for statement in plan.statements(cols, where):
            rows = self.sql(statement)
        return rows

    def rows(self, plan: Plan, cols=("id", "v"), where=None) -> list[tuple]:
        return typed(cols, self.raw_rows(plan, cols, where))

    def expect(self, plan: Plan, expected: list[tuple], cols=("id", "v"), where=None) -> str:
        got = self.rows(plan, cols, where)
        if got != expected:
            raise NoOp(f"returns {one_line(got, 200)}, expected {one_line(expected, 200)}")
        return f"{len(got)} rows, the right ones"

    def leaves(self, fx: Fixture) -> list[str]:
        return [f.leaf for f in fx.files]

    def spoil(self, fx: Fixture, files, how: str = "") -> str:
        """Make `files` unreadable; how, for the reading."""
        how = how or self.SPOIL
        getattr(self.lake, how)(fx, files)
        return "the other files " + ("deleted" if how == "delete" else "corrupted")

    def opens_only(self, what: str, some, expected, every, gone: str) -> str:
        """`some` is right with the other files spoiled, where `every`, reading them all, fails."""

        def control():
            try:
                return every()
            except NoOp as odd:
                # Rows came back, so the engine read past the bad file: not the failure it must be.
                return str(odd)

        return read_without_files(what, some, expected, control, gone)

    # == the probes ============================================================================

    def session(self) -> str:
        """The engine starts and reads one CSV from OneLake. If it cannot, no probe below would be
        about file lists, so the run stops here."""
        self.version = self.start()
        fx = self.lake.fixture("session")
        one = fx.files[0]
        try:
            read = self._read(self.list_plans(fx, [one.leaf]), sorted(one.rows))
        except (Refused, NoOp) as exc:
            raise Broken(f"cannot read one CSV from OneLake: {exc}") from None
        return f"{self.version}; one CSV read, {read}"

    def _read(self, plans: list[Plan], expected, cols=("id", "v")) -> str:
        def ask(plan: Plan) -> str:
            self.prepare(plan)
            return self.expect(plan, expected, cols)

        return first_that_works(plans, ask)

    def manifest_read(self) -> str:
        fx = self.lake.fixture("manifest_read")
        return self._read(self.manifest_plans(fx), fx.rows())

    def manifest_partition(self) -> str:
        fx = self.lake.fixture("manifest_partition")
        expected = sorted((i, f.day) for f in fx.files for i, _ in f.rows)
        return self._read(self.manifest_plans(fx), expected, ("id", "dt"))

    def manifest_prune(self) -> str:
        return self._prune("manifest_prune", self.lake.fixture, self.manifest_plans, self.SPOIL)

    def _prune(self, name: str, make, plans, spoil: str) -> str:
        """Each way is first asked on an intact fixture, so one that never works says so."""
        errors: list[tuple[str, Exception]] = []
        for i in range(len(plans(Fixture("", "")))):
            intact = make(f"{name}_intact_{i}")
            fx = make(f"{name}_{i}")
            sample, plan = plans(intact)[i], plans(fx)[i]
            try:
                self.prepare(sample)
                self.expect(sample, intact.rows(DAY), where=("dt", DAY))
                self.prepare(plan)
                gone = self.spoil(fx, [f for f in fx.files if f.day != DAY], spoil)
                return f"{plan.how}: " + self.opens_only(
                    f"WHERE dt = '{DAY}'",
                    lambda plan=plan: self.rows(plan, where=("dt", DAY)),
                    fx.rows(DAY),
                    lambda plan=plan: self.rows(plan),
                    gone,
                )
            except (Refused, NoOp, Broken) as exc:
                errors.append((plan.how, exc))
        raise all_failed(errors)

    def manifest_update(self) -> str:
        fx = self.lake.fixture("manifest_update")

        def ask(plan: Plan) -> str:
            self.prepare(plan)
            self.expect(plan, fx.rows())
            new = self.lake.add_file(fx, DAY)
            got = self.rows(plan)
            if got != fx.rows():
                raise NoOp(f"{new.leaf} is in the manifest, and the next query returns {got}")
            return f"{new.leaf} added to the manifest, read by the next query"

        return first_that_works(self.manifest_plans(fx), ask)

    def table_folder(self) -> str:
        fx = self.lake.folder_fixture("table_folder", partitioned=False)
        return self._read(self.table_plans(fx, False), fx.rows())

    def table_partition(self) -> str:
        fx = self.lake.folder_fixture("table_partition", partitioned=True)
        expected = sorted((i, f.day) for f in fx.files for i, _ in f.rows)
        return self._read(self.table_plans(fx, True), expected, ("id", "dt"))

    def table_prune(self) -> str:
        """Always corrupted, never deleted: a table over a folder just lists fewer files."""
        return self._prune(
            "table_prune",
            lambda name: self.lake.folder_fixture(name, partitioned=True),
            lambda fx: self.table_plans(fx, True),
            "corrupt",
        )

    def table_new_file(self) -> str:
        errors: list[tuple[str, Exception]] = []
        for i in range(len(self.table_plans(Fixture("", ""), False))):
            fx = self.lake.folder_fixture(f"table_new_file_{i}", partitioned=False)
            plan = self.table_plans(fx, False)[i]
            try:
                self.prepare(plan)
                self.expect(plan, fx.rows())
                new = self.lake.add_file(fx, DAY)
                got = self.rows(plan)
                if got != fx.rows():
                    raise NoOp(f"{new.leaf} is in the folder, and the next query returns {got}")
                return f"{plan.how}: {new.leaf} added to the folder, read by the next query"
            except (Refused, NoOp, Broken) as exc:
                print(f"       {plan.how}: {type(exc).__name__}: {one_line(exc)}", flush=True)
                errors.append((plan.how, exc))
        raise all_failed(errors)

    def table_drop(self) -> str:
        fx = self.lake.folder_fixture("table_drop", partitioned=False)
        there = self.lake.names(fx)

        def ask(plan: Plan) -> str:
            self.prepare(plan)
            self.expect(plan, fx.rows())
            self.sql(f"DROP TABLE {plan.table}")
            left = self.lake.names(fx)
            if left != there:
                raise NoOp(f"DROP TABLE left {len(left)} of the folder's {len(there)} files")
            return f"dropped, the folder's {len(there)} files still there"

        return first_that_works(self.table_plans(fx, False), ask)

    def list_read(self) -> str:
        fx = self.lake.fixture("list_read")
        return self._read(self.list_plans(fx, self.leaves(fx)), fx.rows())

    def calendar_date(self) -> str:
        fx = self.lake.calendar_fixture("calendar_date")
        expected = sorted((i, f.day) for f in fx.files for i, _ in f.rows)
        return self._read(self.calendar_plans(fx), expected, ("id", "dt"))

    def calendar_prune(self) -> str:
        return self._prune(
            "calendar_prune", self.lake.calendar_fixture, self.calendar_plans, "corrupt"
        )

    def _optional(self, name: str, leaves: list[str]) -> str:
        plans = [
            self.parquet_plans(self.lake.parquet_fixture(f"{name}_{state}", state), leaves)
            for state in ("intact", "missing", "corrupt")
        ]
        errors = []
        for intact, missing, corrupt in zip(*plans, strict=True):
            phase = "intact"
            try:
                self.prepare(intact)
                self.expect(intact, [(1, 10), (2, 20), (3, 30)])
                phase = "missing"
                self.prepare(missing)
                self.expect(missing, [(1, 10), (2, 20)])
                phase = "corrupt"
                try:
                    self.prepare(corrupt)
                    self.raw_rows(corrupt, ("id", "v"))
                except Refused as exc:
                    prior = f"{errors[0][0]} failed; " if errors else ""
                    return (
                        f"{prior}{intact.how}: missing input omitted, both valid rows returned; "
                        f"corrupt input rejected: {one_line(exc, 120)}"
                    )
                raise NoOp("also accepts a corrupt Parquet file")
            except (Refused, NoOp, Broken) as exc:
                errors.append((f"{intact.how} ({phase})", exc))
        raise all_failed(errors)

    def parquet_missing(self) -> str:
        return self._optional("parquet_missing", ["a.parquet", "extra.parquet", "b.parquet"])

    def parquet_glob(self) -> str:
        return self._optional("parquet_glob", ["a*.parquet", "extra*.parquet", "b*.parquet"])

    def _import(self, name: str, body: bytes) -> str:
        fx = self.lake.import_fixture(name, body)
        return self._read(self.import_plans(fx, name), [(1, 12), (2, -5)])

    def read_xml(self) -> str:
        return self._import(
            "items.xml",
            b"<items><item><id>1</id><v>12</v></item><item><id>2</id><v>-5</v></item></items>",
        )

    def read_fixed(self) -> str:
        return self._import("lines.txt", b"0010012\n002-005\n")

    def read_excel(self) -> str:
        return self._import("statement.xlsx", statement_xlsx())

    def list_statement(self) -> str:
        fx = self.lake.fixture("list_statement")
        return self._read(self.statement_plans(fx, None), fx.rows())

    def list_session(self) -> str:
        """One statement is SQL alone too, so its plans count here."""
        fx = self.lake.fixture("list_session")
        plans = [*self.statement_plans(fx, None), *self.session_plans(fx, None)]
        return self._read(plans, fx.rows())

    def list_log_filter(self) -> str:
        """A WHERE on the log picks the files. The unfiltered read is prepared before the others
        are spoiled, and must fail after."""
        errors: list[tuple[str, Exception]] = []
        for what, make in (("statement", self.statement_plans), ("session", self.session_plans)):
            for i in range(len(make(Fixture("", ""), DAY))):
                intact = self.lake.fixture(f"log_filter_intact_{what}_{i}")
                fx = self.lake.fixture(f"log_filter_{what}_{i}")
                sample = make(intact, DAY)[i]
                some, every = make(fx, DAY)[i], make(fx, None)[i]
                try:
                    self.prepare(sample)
                    self.expect(sample, intact.rows(DAY))
                    self.prepare(some)
                    self.prepare(every)
                    gone = self.spoil(fx, [f for f in fx.files if f.day != DAY])
                    return f"{some.how}: " + self.opens_only(
                        f"the log's files WHERE dt = '{DAY}'",
                        lambda some=some: self.rows(some),
                        fx.rows(DAY),
                        lambda every=every: self.rows(every),
                        gone,
                    )
                except (Refused, NoOp, Broken) as exc:
                    errors.append((some.how, exc))
        raise all_failed(errors)

    def list_filename(self) -> str:
        fx = self.lake.fixture("list_filename")
        expected = sorted((i, f.leaf) for f in fx.files for i, _ in f.rows)
        return self._read(self.list_plans(fx, self.leaves(fx)), expected, ("id", "file"))

    def list_filename_filter(self) -> str:
        """The files are listed, the filter names one. How the engine spells a file is learned on
        a fixture of its own, so nothing of the one under test is read before files are spoiled."""
        known = self.lake.fixture("list_filename_known")
        errors: list[tuple[str, Exception]] = []
        for i, sample in enumerate(self.list_plans(known, self.leaves(known))):
            fx = self.lake.fixture(f"list_filename_filter_{i}")
            plan = self.list_plans(fx, self.leaves(fx))[i]
            keep_ = fx.files[0]
            try:
                self.prepare(sample)
                spelled = next(
                    str(name)
                    for _, name in self.raw_rows(sample, ("id", "file"))
                    if str(name).endswith(keep_.leaf)
                )
                name = spelled.replace("list_filename_known", f"list_filename_filter_{i}")
                self.prepare(plan)
                gone = self.spoil(fx, fx.files[1:])
                return f"{plan.how}: " + self.opens_only(
                    f"WHERE the file is {keep_.leaf}",
                    lambda plan=plan, name=name: self.rows(plan, where=("file", name)),
                    sorted(keep_.rows),
                    lambda plan=plan: self.rows(plan),
                    gone,
                )
            except StopIteration:
                errors.append((plan.how, NoOp("no row carries the file's name")))
            except (Refused, NoOp, Broken) as exc:
                errors.append((plan.how, exc))
        raise all_failed(errors)


PROBES = [
    ("setup", "the engine starts and reads one CSV from OneLake", "session"),
    ("manifest", "read a table through its symlink manifests", "manifest_read"),
    ("manifest", "the partition column, from the manifest's folder", "manifest_partition"),
    ("manifest", "a partition filter opens only its files", "manifest_prune"),
    ("manifest", "a file added to the manifest is read by the next query", "manifest_update"),
    ("list", "read an explicit list of CSVs", "list_read"),
    ("list", "the list read from the log in the same statement", "list_statement"),
    ("list", "the list read from the log in SQL alone", "list_session"),
    ("list", "a filter on the log opens only the matching files", "list_log_filter"),
    ("list", "the source file name as a column", "list_filename"),
    ("list", "a filter on the file name opens only that file", "list_filename_filter"),
    ("table", "CREATE TABLE over a folder of CSVs", "table_folder"),
    ("table", "the partition column, from the dt= folders", "table_partition"),
    ("table", "a partition filter opens only its files", "table_prune"),
    ("table", "a file added to the folder is read by the next query", "table_new_file"),
    ("table", "DROP TABLE leaves the files", "table_drop"),
    ("calendar", "date from YYYY/MM/DD directories", "calendar_date"),
    ("calendar", "date filter opens only matching directories", "calendar_prune"),
    ("parquet", "skip a missing path, reject corruption", "parquet_missing"),
    ("parquet", "skip an empty glob, reject corruption", "parquet_glob"),
    ("imports", "read repeated XML records", "read_xml"),
    ("imports", "read fixed-width records", "read_fixed"),
    ("imports", "read a workbook with headers on row 8", "read_excel"),
]


def write_step_summary(probe: HiveProbe) -> None:
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if not target:
        return
    lines = [
        f"## Hive-style file lists on OneLake, asked by {probe.TITLE}",
        "",
        *probe.report.markdown(),
        "",
        f"{probe.TITLE} `{probe.version}` · Files/{FOLDER} · run `{probe.run}`",
    ]
    with open(target, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def main(cls) -> int:
    if not any_wanted(PROBES):
        print(f"this run asks none of {', '.join(sorted(asked()))} of this client")
        return 0
    probe = cls(Config.from_env())
    try:
        for group, question, method in PROBES:
            if not wanted(method):
                continue
            ok = probe.report.run(group, question, getattr(probe, method))
            if not ok and method == "session":
                print(f"\nstopped: {probe.TITLE} cannot be asked, so nothing is saved")
                write_step_summary(probe)
                return 1
    finally:
        for what, clean in (("purge", probe.lake.purge), ("close", probe.close)):
            if what == "purge" and keep():
                continue
            try:
                clean()
            except Exception as exc:  # noqa: BLE001 - teardown must not mask the findings
                print(f"  warning: {what} failed: {one_line(exc, 200)}")
    counts = probe.report.tally()
    print(
        f"\n{counts[SUPPORTED]} supported, {counts[REFUSED]} refused, "
        f"{counts[NOOP]} wrong answer, {counts[SKIPPED]} skipped, {counts[BROKEN]} broken"
    )
    write_step_summary(probe)
    probe.report.save(probe.CLIENT, probe.version)
    return 0


def run(cls) -> None:
    code = main(cls)
    sys.stdout.flush()
    # A JVM, gRPC or container thread left behind would hold a plain exit until the job timeout.
    os._exit(code)
