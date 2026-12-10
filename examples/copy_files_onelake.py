"""Upload, list, and download files in OneLake Files/ using azure-storage-file-datalake.

Install:
    pip install azure-storage-file-datalake azure-identity

Run:
    az login
    export FABRIC_WORKSPACE_ID="<workspace-guid>"
    export FABRIC_LAKEHOUSE_ID="<lakehouse-guid>"
    python examples/copy_files_onelake.py
"""

from __future__ import annotations

import os
from pathlib import Path

from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient

ONELAKE_DFS = "onelake.dfs.fabric.microsoft.com"

workspace_id = os.environ["FABRIC_WORKSPACE_ID"]
lakehouse_id = os.environ["FABRIC_LAKEHOUSE_ID"]

# Hand a refreshing TokenCredential directly to DataLakeServiceClient (never a static token string),
# so long uploads refresh automatically instead of failing with 403 after ~1 hour.
service = DataLakeServiceClient(
    account_url=f"https://{ONELAKE_DFS}",
    credential=AzureCliCredential(),
)
fs = service.get_file_system_client(workspace_id)

# 1. Upload a local file (or bytes) to Files/demo/sample.csv
remote_dir = f"{lakehouse_id}/Files/demo"
remote_path = f"{remote_dir}/sample.csv"
payload = b"id,item,price\n1,widget,12.50\n2,gadget,29.95\n"

file_client = fs.get_file_client(remote_path)
file_client.upload_data(payload, overwrite=True)
print(f"Uploaded: abfss://{workspace_id}@{ONELAKE_DFS}/{remote_path}")

# To upload a local file from disk instead:
# with Path("local_file.parquet").open("rb") as fh:
#     fs.get_file_client(f"{remote_dir}/local_file.parquet").upload_data(fh, overwrite=True)

# 2. List files under Files/demo/
for entry in fs.get_paths(path=remote_dir):
    kind = "dir " if entry.is_directory else "file"
    print(f"  [{kind}] {entry.name} ({entry.content_length} bytes)")

# 3. Download a file back to disk
out = Path("downloaded_sample.csv")
out.write_bytes(file_client.download_file().readall())
print(f"Downloaded {out.stat().st_size} bytes to {out}")
