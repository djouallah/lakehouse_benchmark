"""Sail lists only the first page of an Iceberg REST catalog's tables (and namespaces).

A stdlib Iceberg REST catalog that pages its list endpoints, 2 items a page with
`next-page-token`, as the spec allows (OneLake pages at 200). Sail's SHOW TABLES and
SHOW NAMESPACES should return every item; anything short of that is the first page only.
No OneLake, no secrets.
"""

from __future__ import annotations

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PAGE = 2
NAMESPACES = ["ns_a", "ns_b", "ns_c", "ns_d", "ns_e"]
TABLES = ["t1", "t2", "t3", "t4", "t5"]
LOG: list[str] = []


def page(items: list, token: str | None):
    start = int(token or 0)
    nxt = start + PAGE
    return items[start:nxt], (str(nxt) if nxt < len(items) else None)


class Catalog(BaseHTTPRequestHandler):
    def log_message(self, *args) -> None:
        pass

    def reply(self, status: int, body: dict | None = None) -> None:
        data = json.dumps(body or {}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_HEAD(self) -> None:
        LOG.append(f"HEAD {self.path}")
        self.send_response(204)
        self.end_headers()

    def do_GET(self) -> None:
        url = urlparse(self.path)
        token = parse_qs(url.query).get("pageToken", [None])[0]
        LOG.append(f"GET {self.path}")
        parts = url.path.strip("/").split("/")
        if url.path == "/v1/config":
            return self.reply(200, {"defaults": {}, "overrides": {}})
        if url.path == "/v1/namespaces":
            items, nxt = page(NAMESPACES, token)
            return self.reply(200, {"namespaces": [[n] for n in items], "next-page-token": nxt})
        if len(parts) == 3 and parts[1] == "namespaces":
            return self.reply(200, {"namespace": [parts[2]], "properties": {}})
        if len(parts) == 4 and parts[1] == "namespaces" and parts[3] == "tables":
            items, nxt = page(TABLES, token)
            body = {"identifiers": [{"namespace": [parts[2]], "name": t} for t in items]}
            return self.reply(200, {**body, "next-page-token": nxt})
        return self.reply(404, {"error": {"message": "not found", "type": "NotFound", "code": 404}})


def main() -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), Catalog)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    uri = f"http://127.0.0.1:{server.server_address[1]}"
    os.environ["SAIL_CATALOG__LIST"] = f'[{{type="iceberg-rest", uri="{uri}", name="rest"}}]'

    import pysail
    from pysail.spark import SparkConnectServer
    from pyspark.sql import SparkSession

    sail = SparkConnectServer()
    sail.start()
    spark = SparkSession.builder.remote(f"sc://localhost:{sail.listening_address[1]}").getOrCreate()
    print(f"pysail {pysail.__version__}; catalog pages at {PAGE} items")

    failed = False
    for statement, column, expected in (
        ("SHOW TABLES IN rest.ns_a", 1, TABLES),  # namespace, tableName, isTemporary
        ("SHOW NAMESPACES IN rest", 0, NAMESPACES),
    ):
        got = sorted(r[column] for r in spark.sql(statement).collect())
        ok = got == expected
        failed |= not ok
        print(f"{statement}: {got} -> {'OK' if ok else f'expected {expected}'}")
    print("requests:", *LOG, sep="\n  ")
    spark.stop()
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
