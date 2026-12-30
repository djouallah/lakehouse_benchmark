"""Write docs/data/reports.json, the data behind the Bug reports tab of docs/index.html.

Combine the page's annotated examples with additional upstream issues and PRs. Read the
author, dates and resolution from GitHub, not from the text of the examples.

    python .github/scripts/reports_publish.py [page] [target]

In CI it reads the API with GITHUB_TOKEN; by hand, with no GITHUB_TOKEN, through the gh CLI.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

from bench.report import leak_check

PAGE = Path("docs/index.html")
TARGET = Path("docs/data/reports.json")
REPORTER = "djouallah"  # the bench's own reports; issues by others that it links to are context
# Curated by topic, not every issue the author opened. Include earlier OneLake and TPC work,
# SQL/OSSIE, file formats and dbt. Keep unrelated projects and general support questions out.
# Each row is (dashboard group, repository, issues, pull requests).
# fmt: off
UPSTREAM = [
    ("Iceblood", "nicosuave/iceblood", (
        1292, 1321, 1324, 1326, 1613, 1616, 1617, 1618, 1700, 1701, 1702,
        1742, 1743, 1744, 1745, 1809, 1862, 1863, 1864, 1866, 1867, 1868, 1908, 1909,
    ), (1648,)),
    ("Iceblood", "ethan-tyler/delta-blood", (2, 3), ()),
    ("Polars", "pola-rs/polars", (
        14948, 15254, 16659, 21778, 23651, 27725, 29050, 29876, 29877, 29878, 29879, 29880,
        29969, 29970, 30985, 31034, 31035, 31041, 31042, 31043, 31044, 31058, 31059, 31067,
        31178, 31179, 31180, 31181, 31182, 31183, 31184, 31185, 31186, 31187, 31188, 31189,
        31190, 31355, 31356, 31357, 31358, 31359, 31372, 31373, 31412, 31413, 31414, 31415,
        31416, 31418, 31597, 31598, 31599, 31768, 31769, 31770, 31848, 31849, 31850, 31851,
        31852, 31869, 31870,
    ), ()),
    ("dbt-polars", "datamindedbe/dbt-polars", (31, 33, 34, 35, 36, 48, 82),
     (46, 47, 69, 71, 72, 74, 83)),
    ("LakeSail", "lakehq/sail", (
        197, 742, 747, 748, 749, 793, 802, 803, 809, 830, 1210, 1214, 1219, 1220, 1229,
        1230, 1730, 1805, 1823, 1834, 2530, 2698, 2717, 2852, 3292, 3320,
    ), (1217, 1228, 1737, 2639)),
    ("DuckDB", "duckdb/duckdb", (
        1322, 2902, 4330, 6733, 8927, 9664, 10192, 11359, 16989, 18826, 24507, 24956,
        29524, 29525,
    ), (24645, 24957)),
    ("DuckDB", "duckdb/duckdb-iceberg", (
        34, 66, 84, 156, 195, 213, 218, 382, 453, 479, 499, 826, 965, 966,
        1200, 1212, 1299, 1349, 1475, 1541, 1604, 1606, 1717,
    ), (609, 612, 1009, 1331, 1342, 1365, 1429, 1858)),
    ("DuckDB", "duckdb/duckdb-delta", (
        1, 43, 78, 81, 83, 84, 85, 117, 146, 159, 163, 169, 173, 175, 191, 199, 218,
        234, 235, 267, 268, 280, 295, 298, 299, 307, 412, 432,
    ), (316,)),
    ("DuckDB", "duckdb/duckdb-azure", (176, 226), (170, 174, 191)),
    ("DuckDB", "duckdb/duckdb-avro", (), (92, 95)),
    ("DuckDB", "duckdb/duckdb-aws-glue", (37,), ()),
    ("DuckDB", "dbt-labs/dbt", (16277, 17509), ()),
    ("Databend", "databendlabs/databend", (
        11528, 11530, 11533, 12106, 12461, 12764, 13421, 13429, 15861, 20746,
    ), (20589,)),
    ("chDB", "ClickHouse/ClickHouse", (126629,), ()),
    ("chDB", "chdb-io/chdb", (55, 73, 76, 209, 265, 409), ()),
    ("Daft", "Eventual-Inc/Daft", (
        2231, 2305, 2427, 2468, 2808, 2988, 3307, 3867, 3940, 4035, 4036, 4039,
        4040, 4081, 4177, 4373, 4492, 4759, 4960, 5079, 5098, 5249, 5389,
    ), (2460,)),
    ("pyiceberg", "apache/iceberg-python", (
        387, 406, 407, 408, 527, 674, 709, 723, 727, 1004, 1006, 1013, 1254, 1718,
        2052, 2326, 2328, 2346, 2490, 2592,
    ), ()),
    ("pyiceberg", "apache/iceberg", (7012, 7013, 7473, 7965, 7977, 7979), ()),
    ("delta-rs", "delta-io/delta-rs", (
        655, 678, 680, 734, 764, 769, 816, 931, 1174, 1330, 1354, 1418, 1632, 1740, 1772,
        1779, 1838, 2097, 2212, 2309, 2447, 2501, 2545, 2968, 3076, 3102, 3106, 3211, 3236,
        3243, 3493, 4147, 4397, 4417,
    ), (4677,)),
    ("Delta Kernel", "delta-io/delta-kernel-rs", (968, 1024, 1261, 2433), (2437,)),
    ("DataFusion", "apache/datafusion", (5646, 12772, 13993, 16833, 28034, 28035), ()),
    ("DataFusion", "apache/datafusion-python", (157, 536, 891, 1206, 1207, 1356), (1357, 1359)),
    ("pg_lake", "Snowflake-Labs/pg_lake", (122, 128, 130, 133, 134, 152), ()),
    ("StarRocks", "StarRocks/starrocks", (79806, 85330), ()),
    ("StarRocks", "StarRocks/dbt-starrocks", (150,), ()),
    ("Iceberg Go", "apache/iceberg-go", (2159, 2311, 2312, 2719, 2720), ()),
    ("OSSIE", "apache/ossie", (580, 770, 821), (1200,)),
]
# fmt: on
# Closed as completed on GitHub, but nothing was fixed: the issue list says why.
NOT_FIXED = {
    "duckdb/duckdb-iceberg#1006": "closed: DuckDB always writes positional deletes",
    "ClickHouse/ClickHouse#126628": (
        "closed: expected behavior, cast_keep_nullable = 1 is the opt-in"
    ),
    "ClickHouse/ClickHouse#126633": "closed: kept in ClickHouse Cloud only",
    "ClickHouse/ClickHouse#106707": (
        "closed: allow_lossy_numeric_supertype is the opt-in; the bench sets it"
    ),
}
# Issues closed unfixed whose ask a later pull request delivered: the issue counts as fixed, on the
# day that pull request merged.
FIXED_BY = {
    # drop a table (with purge): SQL DROP TABLE ... PURGE on a register_catalog catalog.
    "pola-rs/polars#30211": "pola-rs/polars#30247",
    # min/max from the manifest statistics, without opening the data files.
    "pola-rs/polars#30224": "pola-rs/polars#30690",
}
LINK = re.compile(r'href="https://github\.com/([\w.-]+/[\w.-]+)/(issues|pull)/(\d+)"')


def parse(page: str) -> list[dict]:
    """One entry per GitHub link in the issue list, under the engine its list item names."""
    start = page.index('<section class="details" id="issues"')
    section = page[start : page.index("</section>", start)]
    out, seen = [], set()
    for li in re.findall(r"<li>(.*?)</li>", section, re.S):
        engine = re.search(r"<b>([^<]+)</b>", li).group(1)
        for repo, kind, number in LINK.findall(li):
            key = f"{repo}#{number}"
            if key in seen:
                continue
            seen.add(key)
            out.append({"engine": engine, "id": key, "kind": "pr" if kind == "pull" else "issue"})
    return out


def catalog(page: str) -> list[dict]:
    """An annotated link takes precedence if a report is later discussed on the page."""
    items = {item["id"].lower(): item for item in parse(page)}
    for engine, repo, issues, prs in UPSTREAM:
        for kind, numbers in (("issue", issues), ("pr", prs)):
            for number in numbers:
                key = f"{repo}#{number}"
                items.setdefault(key.lower(), {"engine": engine, "id": key, "kind": kind})
    return list(items.values())


def _api(path: str, token: str | None) -> dict:
    if token:
        req = urllib.request.Request(f"https://api.github.com/{path}")
        req.add_header("Accept", "application/vnd.github+json")
        req.add_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.load(r)
    # by hand: the gh CLI's own login
    return json.loads(subprocess.run(["gh", "api", path], capture_output=True, check=True).stdout)


def fetch(item: dict, token: str | None) -> dict:
    """The entry with what GitHub knows about it: title, author, state, dates."""
    repo, number = item["id"].split("#")
    gh = _api(f"repos/{repo}/issues/{number}", token)
    merged = (gh.get("pull_request") or {}).get("merged_at")
    closed = gh.get("closed_at")
    if item["kind"] == "pr":
        fixed = merged is not None
    else:
        fixed = gh["state_reason"] == "completed" and item["id"] not in NOT_FIXED
    if item["id"] in FIXED_BY:
        pr_repo, pr_number = FIXED_BY[item["id"]].split("#")
        merged = _api(f"repos/{pr_repo}/pulls/{pr_number}", token).get("merged_at")
        fixed = merged is not None
    return {
        **item,
        "url": gh["html_url"],
        "title": gh["title"],
        "author": gh["user"]["login"],
        "opened": gh["created_at"][:10],
        "closed": (merged or closed or "")[:10] or None,
        "state": "fixed" if fixed else "open" if gh["state"] == "open" else "closed",
        "note": NOT_FIXED.get(item["id"]),
    }


def main() -> None:
    page = Path(sys.argv[1]) if len(sys.argv) > 1 else PAGE
    target = Path(sys.argv[2]) if len(sys.argv) > 2 else TARGET
    token = os.environ.get("GITHUB_TOKEN")
    items = [fetch(i, token) for i in catalog(page.read_text(encoding="utf-8"))]
    out = {
        "reporter": REPORTER,
        "updated": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "items": items,
    }
    text = json.dumps(out, indent=1, ensure_ascii=False) + "\n"
    target.write_text(text, encoding="utf-8")
    leak_check([target])
    mine = [i for i in items if i["author"] == REPORTER]
    print(
        f"{len(items)} links, {len(mine)} by {REPORTER}, "
        f"{sum(i['state'] == 'fixed' for i in mine)} of them fixed or merged -> {target}"
    )


if __name__ == "__main__":
    main()
