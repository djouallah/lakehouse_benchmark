# OneLake Iceberg examples

Minimal, self-contained Python scripts showing how to attach the Microsoft Fabric OneLake Iceberg
REST catalog, read and write Iceberg tables, and copy files to/from OneLake `Files/`.

Every snippet uses the exact flags and workarounds verified by this benchmark (no credential vending
tax, correct Linux vs. Windows transport, OneLake catalog options, and clean shutdown).

## Prerequisites

1. A Fabric lakehouse with **Lakehouse schemas** enabled (cannot be turned on after creation).
2. Local auth via Azure CLI (`az login`), or `notebookutils.credentials.getToken("storage")` inside
   a Fabric Python notebook.
3. Set your workspace and lakehouse **GUIDs** (display names do not resolve in the Iceberg REST
   catalog):

```bash
export FABRIC_WORKSPACE_ID="<workspace-guid>"
export FABRIC_LAKEHOUSE_ID="<lakehouse-guid>"
```

On Windows PowerShell:

```powershell
$env:FABRIC_WORKSPACE_ID = "<workspace-guid>"
$env:FABRIC_LAKEHOUSE_ID = "<lakehouse-guid>"
```

## Examples

| Script | What it shows | Install |
|---|---|---|
| [duckdb_onelake.py](./duckdb_onelake.py) | Attach OneLake Iceberg REST catalog in DuckDB, create & query a table, read `Files/` over `abfss://` | `pip install "duckdb>=2" azure-identity` |
| [polars_onelake.py](./polars_onelake.py) | Attach OneLake Iceberg REST catalog to Polars `SQLContext`, create & query a table, scan `Files/` | `pip install "polars[iceberg]>=2.2" "pyiceberg[pyarrow,adlfs]>=0.12" azure-identity` |
| [lakesail_onelake.py](./lakesail_onelake.py) | Start in-process LakeSail (Rust Spark Connect), attach OneLake Iceberg catalog, create & query a table | `pip install "pysail>=0.8" "pyspark-client>=4.3" azure-identity` |
| [copy_files_onelake.py](./copy_files_onelake.py) | Upload, list, and download files in OneLake `Files/` using `azure-storage-file-datalake` | `pip install azure-storage-file-datalake azure-identity` |

For an interactive notebook that runs directly inside Microsoft Fabric (using `notebookutils` with
no local setup), see [notebooks/onelake_duckdb_polars.ipynb](../notebooks/onelake_duckdb_polars.ipynb).
