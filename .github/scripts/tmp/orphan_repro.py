# ruff: noqa: E501
"""TEMPORARY: what Iceblood's remove_orphan_files takes for an orphan on OneLake."""

from bench import auth, onelake
from bench.config import ICEBERG_ENDPOINT, Config
from bench.tpch.engines.iceblood_iceberg import connect, iceblood_version

cfg = Config.from_env()
print("iceblood", iceblood_version())
fs = onelake.file_system(cfg)
base = f"{cfg.lakehouse_id}/Tables/_bench_capability/aged_orphans_iceblood"
for p in fs.get_paths(base):
    print(
        "DIR " if p.is_directory else "file", p.last_modified, p.content_length, p.name[len(base) :]
    )
con = connect(auth.onelake_token())
con.execute(
    f"ATTACH '{cfg.warehouse}' AS onelake (TYPE iceberg, URI '{ICEBERG_ENDPOINT}', "
    "TOKEN getenv('AZURE_STORAGE_TOKEN'), STAGE_CREATE_TABLES false)"
)
con.execute('USE onelake."_bench_capability"')
for sql in (
    "SELECT current_timestamp",
    "CALL system.remove_orphan_files(table => '_bench_capability.aged_orphans_iceblood', dry_run => true)",
    "CALL system.remove_orphan_files(table => '_bench_capability.aged_orphans_iceblood')",
):
    print("\n>", sql)
    try:
        for row in con.sql(sql).fetchall():
            print(
                "  ",
                tuple(
                    str(v).replace(cfg.workspace_id, "<ws>").replace(cfg.lakehouse_id, "<lh>")
                    for v in row
                ),
            )
    except Exception as exc:  # noqa: BLE001
        print(
            "  ",
            type(exc).__name__,
            str(exc).replace(cfg.workspace_id, "<ws>").replace(cfg.lakehouse_id, "<lh>"),
        )
print("\nafter")
for p in fs.get_paths(base):
    print("DIR " if p.is_directory else "file", p.name[len(base) :])
