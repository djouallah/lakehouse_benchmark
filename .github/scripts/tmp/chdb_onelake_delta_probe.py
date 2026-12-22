"""TEMPORARY: can chDB read a Delta table on OneLake, and with which login?

delta-rs writes three rows, then chDB's deltaLakeAzure() reads them with a SAS and with workload
identity, over the blob and the dfs address. The table is deleted at the end.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import chdb
import pyarrow as pa
from deltalake import write_deltalake

from bench import auth, scrub
from bench.capability.delta import DeltaOracle
from bench.tpch.config import TpchConfig
from bench.tpch.engines.pyspark_gluten_iceberg import onelake_sas

EXPECTED = "1,10\n2,20\n3,30"


def main() -> int:
    workspace, lakehouse = os.environ["FABRIC_WORKSPACE_ID"], os.environ["FABRIC_LAKEHOUSE_ID"]
    cfg = TpchConfig(workspace_id=workspace, lakehouse_id=lakehouse, sf=1, engine="chdb_iceberg")
    oracle = DeltaOracle(cfg)
    name = f"chdb_probe_{os.environ.get('GITHUB_RUN_ID', 'local')}"
    path = oracle.relative(name)
    data = pa.table({"id": [1, 2, 3], "v": [10, 20, 30]})
    write_deltalake(oracle.uri(name), data, storage_options=oracle.storage_options())
    print(f"chdb {chdb.__version__}; delta-rs wrote {EXPECTED.splitlines()}", flush=True)

    sas, _ = onelake_sas(workspace, lakehouse)
    token_file = Path(tempfile.mkdtemp()) / "assertion"
    client, tenant = os.environ["AZURE_CLIENT_ID"], os.environ["AZURE_TENANT_ID"]
    works = []
    try:
        for kind in ("blob", "dfs"):
            host = f"https://onelake.{kind}.fabric.microsoft.com"
            identity = f"extra_credentials(client_id = '{client}', tenant_id = '{tenant}')"
            sources = {
                f"SAS connection string, {kind}": (
                    f"'BlobEndpoint={host};SharedAccessSignature={sas}', '{workspace}', '{path}'"
                ),
                f"SAS in the URL, {kind}": f"'{host}/?{sas}', '{workspace}', '{path}'",
                f"workload identity, {kind}": f"'{host}', '{workspace}', '{path}', {identity}",
            }
            for label, source in sources.items():
                token_file.write_text(auth._github_oidc_assertion(), encoding="utf-8")
                os.environ["AZURE_FEDERATED_TOKEN_FILE"] = str(token_file)
                try:
                    got = str(
                        chdb.query(f"SELECT id, v FROM deltaLakeAzure({source}) ORDER BY id", "CSV")
                    ).strip()
                except Exception as exc:  # noqa: BLE001 - the refusal is the answer
                    scrub.safe_print(f"NO   {label}: {scrub.scrub_exc(exc, 700)}")
                    continue
                if got == EXPECTED:
                    works.append(label)
                    print(f"YES  {label}", flush=True)
                else:
                    scrub.safe_print(f"NO   {label}: read {got[:200]!r}")
    finally:
        token_file.unlink(missing_ok=True)
        oracle.fs().get_directory_client(path).delete_directory()
    print(f"\nchDB reads Delta on OneLake with: {works or 'nothing'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
