"""Sail reads back an Iceberg table on OneLake, written and read by GUID and by friendly name.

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
        [
            "az",
            "account",
            "get-access-token",
            "--resource",
            "https://storage.azure.com",
            "--query",
            "accessToken",
            "-o",
            "tsv",
        ],
        text=True,
    ).strip()


def sail(url: str, statements: list[str]) -> list[str]:
    """Run statements in a fresh Sail server with OneLake at `url`, one output line each."""
    tok = token()
    os.environ["AZURE_STORAGE_TOKEN"] = tok
    os.environ["SAIL_CATALOG__LIST"] = (
        f'[{{type="onelake", name="onelake", url="{url}", api="iceberg", bearer_token="{tok}"}}]'
    )
    from pysail.spark import SparkConnectServer
    from pyspark.sql import SparkSession

    server = SparkConnectServer()
    server.start()
    spark = SparkSession.builder.remote(
        f"sc://localhost:{server.listening_address[1]}"
    ).getOrCreate()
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


def names(workspace_id: str, lakehouse_id: str) -> str:
    """`<workspace>/<lakehouse>.Lakehouse` from the Fabric API."""
    tok = subprocess.check_output(
        [
            "az",
            "account",
            "get-access-token",
            "--resource",
            "https://api.fabric.microsoft.com",
            "--query",
            "accessToken",
            "-o",
            "tsv",
        ],
        text=True,
    ).strip()

    def get(path: str) -> dict:
        req = urllib.request.Request(
            f"https://api.fabric.microsoft.com/v1/{path}",
            headers={"Authorization": f"Bearer {tok}"},
        )
        return json.load(urllib.request.urlopen(req))

    ws = get(f"workspaces/{workspace_id}")["displayName"]
    lh = get(f"workspaces/{workspace_id}/lakehouses/{lakehouse_id}")["displayName"]
    return f"{ws}/{lh}.Lakehouse"


def reported_form(guid_url: str, workspace_id: str) -> str:
    """Whether OneLake reports the table by GUID or by name (no values in the log)."""
    req = urllib.request.Request(
        f"{ICEBERG}/{guid_url}/namespaces/{NS}/tables/{TABLE}",
        headers={"Authorization": f"Bearer {token()}"},
    )
    body = json.load(urllib.request.urlopen(req))
    forms = []
    for key, value in [
        ("location", body["metadata"]["location"]),
        ("metadata-location", body.get("metadata-location") or ""),
    ]:
        forms.append(f"{key}={'GUID' if workspace_id in value else 'name'}")
    return ", ".join(forms)


def run(mode: str, url: str) -> None:
    """Each phase in its own process: Sail reads its catalog list once, at server start."""
    statements = {
        "write": [
            f"CREATE SCHEMA IF NOT EXISTS {NS}",
            f"DROP TABLE IF EXISTS {NS}.{TABLE}",
            f"CREATE TABLE {NS}.{TABLE} USING iceberg"
            " AS SELECT * FROM VALUES (1), (2), (3) AS v(x)",
        ],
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
    ws_id, lh_id = os.environ["FABRIC_WORKSPACE_ID"], os.environ["FABRIC_LAKEHOUSE_ID"]
    urls = {"GUID": f"{ws_id}/{lh_id}", "name": names(ws_id, lh_id)}
    me = [sys.executable, __file__]
    results = {}
    for write_by in urls:
        print(f"=== write with the {write_by} url", flush=True)
        subprocess.run(me + ["write", urls[write_by]], check=True)
        print(f"OneLake reports: {reported_form(urls['GUID'], ws_id)}", flush=True)
        for read_by in urls:
            out = subprocess.run(me + ["read", urls[read_by]], capture_output=True, text=True)
            print(f"--- read with the {read_by} url")
            print(out.stdout + (out.stderr[-1500:] if out.returncode else ""), end="")
            results[f"write {write_by} / read {read_by}"] = (
                "OK   SELECT" in out.stdout and "[(3,)]" in out.stdout
            )
        subprocess.run(me + ["drop", urls["GUID"]], check=True)
    print("--- summary")
    for k, v in results.items():
        print(f"{'OK  ' if v else 'FAIL'} {k}")
    sys.exit(0 if all(results.values()) else 1)
