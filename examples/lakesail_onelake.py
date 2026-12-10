"""Attach the OneLake Iceberg REST catalog in LakeSail (Rust Spark Connect, no JVM).

Install:
    pip install "pysail>=0.8" "pyspark-client>=4.3" azure-identity

Run:
    az login
    export FABRIC_WORKSPACE_ID="<workspace-guid>"
    export FABRIC_LAKEHOUSE_ID="<lakehouse-guid>"
    python examples/lakesail_onelake.py
"""

from __future__ import annotations

import os

from azure.identity import AzureCliCredential
from pysail.spark import SparkConnectServer
from pyspark.sql import SparkSession

ONELAKE_DFS = "onelake.dfs.fabric.microsoft.com"
STORAGE_SCOPE = "https://storage.azure.com/.default"

workspace_id = os.environ["FABRIC_WORKSPACE_ID"]
lakehouse_id = os.environ["FABRIC_LAKEHOUSE_ID"]
warehouse = f"{workspace_id}/{lakehouse_id}"
schema = "demo"

# In a Fabric notebook, replace this with: notebookutils.credentials.getToken("storage")
token = AzureCliCredential().get_token(STORAGE_SCOPE).token

# Sail reads its configuration from the environment once when SparkConnectServer starts.
# AZURE_STORAGE_TOKEN signs storage reads/writes (Sail does not use vended credentials).
os.environ["AZURE_STORAGE_TOKEN"] = token
os.environ["SAIL_OPTIMIZER__ENABLE_JOIN_REORDER"] = "true"
os.environ["SAIL_EXECUTION__COLLECT_STATISTICS"] = "true"
os.environ["SAIL_CATALOG__LIST"] = (
    f'[{{type="onelake", url="{warehouse}", api="iceberg", '
    f'bearer_token="{token}", name="onelake"}}]'
)

server = SparkConnectServer()
server.start()
spark = None
try:
    _, port = server.listening_address
    spark = SparkSession.builder.remote(f"sc://localhost:{port}").getOrCreate()

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS onelake.{schema}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS onelake.{schema}.orders (
            id BIGINT,
            item STRING,
            price DOUBLE
        ) USING iceberg
    """)
    spark.sql(f"""
        INSERT INTO onelake.{schema}.orders
        VALUES (1, 'widget', 12.50), (2, 'gadget', 29.95)
    """)
    spark.sql(f"SELECT * FROM onelake.{schema}.orders ORDER BY id").show()

    # Reading raw CSV files from OneLake Files/ over abfss://:
    # files_uri = f"abfss://{workspace_id}@{ONELAKE_DFS}/{lakehouse_id}/Files/demo/sample.csv"
    # spark.read.option("header", "true").csv(files_uri).show()
finally:
    # Sail's gRPC threads are non-daemon; always stop both handles so the process exits cleanly.
    if spark is not None:
        spark.stop()
    server.stop()
