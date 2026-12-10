"""Attach the OneLake Iceberg REST catalog in DuckDB, write & read a table, and read Files/.

Install:
    pip install "duckdb>=2" azure-identity

Run:
    az login
    export FABRIC_WORKSPACE_ID="<workspace-guid>"
    export FABRIC_LAKEHOUSE_ID="<lakehouse-guid>"
    python examples/duckdb_onelake.py
"""

from __future__ import annotations

import os
import platform

import duckdb
from azure.identity import AzureCliCredential

ICEBERG_ENDPOINT = "https://onelake.table.fabric.microsoft.com/iceberg"
ONELAKE_DFS = "onelake.dfs.fabric.microsoft.com"
STORAGE_SCOPE = "https://storage.azure.com/.default"

workspace_id = os.environ["FABRIC_WORKSPACE_ID"]
lakehouse_id = os.environ["FABRIC_LAKEHOUSE_ID"]
warehouse = f"{workspace_id}/{lakehouse_id}"
schema = "demo"

# In a Fabric notebook, replace this with: notebookutils.credentials.getToken("storage")
token = AzureCliCredential().get_token(STORAGE_SCOPE).token

# DuckDB's azure extension needs curl transport on Linux for the OneLake TLS handshake,
# and its default transport on Windows.
transport = "default" if platform.system() == "Windows" else "curl"

conn = duckdb.connect()
conn.sql(f"""
    SET GLOBAL azure_transport_option_type = '{transport}';
    SET preserve_insertion_order = false;

    CREATE OR REPLACE SECRET onelake_storage (
        TYPE azure,
        PROVIDER access_token,
        ACCESS_TOKEN '{token}'
    );

    -- ACCESS_DELEGATION_MODE 'none' avoids ~7s/table credential-vending round trips.
    -- STAGE_CREATE_TABLES false + SKIP_CREATE_TABLE_METADATA_UPDATES true are required
    -- for OneLake Iceberg writes.
    ATTACH OR REPLACE '{warehouse}' AS onelake (
        TYPE ICEBERG,
        URI '{ICEBERG_ENDPOINT}',
        TOKEN '{token}',
        ACCESS_DELEGATION_MODE 'none',
        STAGE_CREATE_TABLES false,
        SKIP_CREATE_TABLE_METADATA_UPDATES true
    );
""")

conn.sql(f"CREATE SCHEMA IF NOT EXISTS onelake.{schema}")
conn.sql(f"""
    CREATE OR REPLACE TABLE onelake.{schema}.orders AS
    SELECT * FROM (VALUES (1, 'widget', 12.50), (2, 'gadget', 29.95)) AS t(id, item, price)
""")
print(conn.sql(f"SELECT * FROM onelake.{schema}.orders ORDER BY id").fetchall())

# Reading raw CSV or Parquet files from OneLake Files/ uses the same storage secret:
# files_uri = f"abfss://{workspace_id}@{ONELAKE_DFS}/{lakehouse_id}/Files/demo/sample.csv"
# print(conn.sql(f"SELECT * FROM read_csv('{files_uri}')").fetchall())

conn.close()
