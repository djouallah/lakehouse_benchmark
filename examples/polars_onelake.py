"""Attach the OneLake Iceberg REST catalog in Polars SQL, write & read a table, and scan Files/.

Install:
    pip install "polars[iceberg]>=2.2" "pyiceberg[pyarrow,adlfs]>=0.12" azure-identity

Run:
    az login
    export FABRIC_WORKSPACE_ID="<workspace-guid>"
    export FABRIC_LAKEHOUSE_ID="<lakehouse-guid>"
    python examples/polars_onelake.py
"""

from __future__ import annotations

import os

import polars as pl
from azure.identity import AzureCliCredential
from pyiceberg.catalog import load_catalog

ICEBERG_ENDPOINT = "https://onelake.table.fabric.microsoft.com/iceberg"
ONELAKE_BLOB = "onelake.blob.fabric.microsoft.com"
ONELAKE_DFS = "onelake.dfs.fabric.microsoft.com"
STORAGE_SCOPE = "https://storage.azure.com/.default"

workspace_id = os.environ["FABRIC_WORKSPACE_ID"]
lakehouse_id = os.environ["FABRIC_LAKEHOUSE_ID"]
warehouse = f"{workspace_id}/{lakehouse_id}"
schema = "demo"

# In a Fabric notebook, replace this with: notebookutils.credentials.getToken("storage")
token = AzureCliCredential().get_token(STORAGE_SCOPE).token

# pyiceberg takes the catalog REST token (`token`) and storage token (`adls.token`) separately.
catalog = load_catalog(
    "onelake",
    **{
        "uri": ICEBERG_ENDPOINT,
        "token": token,
        "warehouse": warehouse,
        "adls.account-name": "onelake",
        "adls.account-host": ONELAKE_BLOB,
        "adls.token": token,
    },
)

storage_options = {"bearer_token": token}
ctx = pl.SQLContext().register_catalog("onelake", catalog, storage_options=storage_options)

ctx.execute(f"CREATE SCHEMA IF NOT EXISTS onelake.{schema}")
ctx.execute(f"""
    CREATE TABLE IF NOT EXISTS onelake.{schema}.orders (
        id BIGINT,
        item VARCHAR,
        price DOUBLE
    )
""")
ctx.execute(f"""
    INSERT INTO onelake.{schema}.orders
    VALUES (1, 'widget', 12.50), (2, 'gadget', 29.95)
""")
print(ctx.execute(f"SELECT * FROM onelake.{schema}.orders ORDER BY id", eager=True))

# Scanning raw CSV or Parquet files from OneLake Files/ with the same bearer token:
# files_uri = f"abfss://{workspace_id}@{ONELAKE_DFS}/{lakehouse_id}/Files/demo/sample.csv"
# print(pl.scan_csv(files_uri, storage_options=storage_options).collect())
