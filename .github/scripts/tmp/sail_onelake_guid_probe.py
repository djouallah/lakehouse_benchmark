"""Sail reads back an Iceberg table it wrote on OneLake through the GUID address.

lakehq/sail#3149: OneLake reports a table by its friendly name while the metadata Sail wrote
holds GUID paths, and Sail read <workspace-name>/<item-id>/... (400). Writes a 3-row table with
`url="<workspace-id>/<lakehouse-id>"`, then reads it with that url and with the friendly-name
url OneLake reports, each in a fresh Sail server. Drops the table at the end.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.request

NS, TABLE = "sail_guid_probe", "t"
ICEBERG = "https://onelake.table.fabric.microsoft.com/iceberg/v1"


def token() -> str:
    return subprocess.check_output(
        ["az", "account", "get-access-token", "--resource", "https://storage.azure.com",
         "--query", "accessToken", "-o", "tsv"], text=True).strip()


def sail(url: str, statements: list[str]) -> list[str]:
    """Run statements in a fresh Sail server with OneLake at `url`; return one line per statement."""
    tok = token()
    os.environ["AZURE_STORAGE_TOKEN"] = tok
    os.environ["SAIL_CATALOG__LIST"] = (
        f'[{{type="onelake", name="onelake", url="{url}", api="iceberg", bearer_token="{tok}"}}]')
    from pysail.spark import SparkConnectServer
    from pyspark.sql import SparkSession

    server = SparkConnectServer()
    server.start()
    spark = SparkSession.builder.remote(f"sc://localhost:{server.listening_address[1]}").getOrCreate()
    out = []
    try:
        for q in statements:
            try:
                rows = [tuple(r) for r in spark.sql(q).collect()]
                out.append(f"OK   {q} -> {rows[:3]}")
            except Exception as e:  # report and go on
                out.append(f"FAIL {q} -> {str(e).splitlines()[0][:300]}")
    finally:
        spark.stop()
        server.stop()
    return out


def friendly_url(guid_url: str) -> str:
    """The `<workspace>/<item>.<type>` OneLake reports for the table written through the GUIDs."""
    req = urllib.request.Request(f"{ICEBERG}/{guid_url}/namespaces/{NS}/tables/{TABLE}",
                                 headers={"Authorization": f"Bearer {token()}"})
    location = json.load(urllib.request.urlopen(req))["metadata"]["location"]
    # abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<item>.<type>/Tables/...
    workspace, rest = location.removeprefix("abfss://").split("@", 1)
    item = rest.split("/")[1]
    print(f"OneLake reports the table at {location}")
    return f"{workspace}/{item}"


def run(mode: str, url: str) -> None:
    """Each phase in its own process: Sail reads its catalog list once, at server start."""
    statements = {
        "write": [f"CREATE SCHEMA IF NOT EXISTS {NS}", f"DROP TABLE IF EXISTS {NS}.{TABLE}",
                  f"CREATE TABLE {NS}.{TABLE} USING iceberg AS SELECT * FROM VALUES (1), (2), (3) AS v(x)"],
        "read": [f"SELECT count(*) FROM {NS}.{TABLE}"],
        "drop": [f"DROP TABLE IF EXISTS {NS}.{TABLE}"],
    }[mode]
    for line in sail(url, statements):
        print(line, flush=True)


if __name__ == "__main__":
    if len(sys.argv) == 3:
        run(sys.argv[1], sys.argv[2])
        sys.exit(0)
    import pysail
    print(f"pysail {pysail.__version__}")
    guid = f'{os.environ["FABRIC_WORKSPACE_ID"]}/{os.environ["FABRIC_LAKEHOUSE_ID"]}'
    me = [sys.executable, __file__]
    subprocess.run(me + ["write", guid], check=True)
    name = friendly_url(guid)
    results = {}
    for label, url in [("GUID url", guid), ("name url", name)]:
        print(f"--- read with {label}")
        out = subprocess.run(me + ["read", url], capture_output=True, text=True)
        print(out.stdout + out.stderr[-2000:] if out.returncode else out.stdout, end="")
        results[label] = "OK   SELECT" in out.stdout and "[(3,)]" in out.stdout
    subprocess.run(me + ["drop", guid], check=True)
    print("--- summary", results)
    sys.exit(0 if all(results.values()) else 1)
