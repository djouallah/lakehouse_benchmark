"""TEMPORARY: what fct_scada's Delta log holds -- the table configuration, and which columns each
data file has min/max statistics for (datamindedbe/dbt-polars#72). Read-only."""

import json
from collections import Counter

from bench import onelake, scrub
from bench.workload.config import WorkloadConfig

cfg = WorkloadConfig.from_env()
fs = onelake.file_system(cfg)
root = f"{cfg.lakehouse_id}/Tables/dbt_polars_delta_landing/fct_scada/_delta_log"
logs = sorted(p.name for p in fs.get_paths(root) if p.name.endswith(".json"))
scrub.safe_print(f"commits: {len(logs)}")
with_stats, total, cols, nrec = Counter(), 0, None, Counter()
for name in logs:
    text = fs.get_file_client(name).download_file().readall().decode()
    version = name.rsplit("/", 1)[-1]
    for line in text.splitlines():
        action = json.loads(line)
        if "metaData" in action:
            scrub.safe_print(f"{version} configuration: {action['metaData'].get('configuration')}")
            cols = [f["name"] for f in json.loads(action["metaData"]["schemaString"])["fields"]]
        if "commitInfo" in action:
            scrub.safe_print(f"{version} operation: {action['commitInfo'].get('operation')}"
                             f" {action['commitInfo'].get('operationParameters', {})}"[:300])
        if "add" in action:
            total += 1
            stats = json.loads(action["add"].get("stats") or "{}")
            nrec[len(stats.get("minValues", {}))] += 1
            for c in stats.get("minValues", {}):
                with_stats[c] += 1
scrub.safe_print(f"data files added: {total}; files by number of columns with min stats: {dict(nrec)}")
for key in ("file", "SETTLEMENTDATE", "DUID"):
    pos = cols.index(key) + 1 if cols and key in cols else None
    scrub.safe_print(f"{key} (column {pos}): min/max in {with_stats[key]} of {total} files")
