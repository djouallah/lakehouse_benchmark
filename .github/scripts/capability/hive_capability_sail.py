"""LakeSail reading raw CSVs in OneLake from a list of files: Spark's statements, byte for byte.

The server and its credential are the Delta grid's (delta_capability_sail.py).
"""

from __future__ import annotations

from delta_capability_sail import SailDelta
from hive_capability_spark import SparkHive
from hive_probe import run


class SailHive(SparkHive):
    CLIENT, TITLE = "sail", "LakeSail"
    # Unlike Spark it skips a missing file and refuses a bad number.
    SPOIL = "corrupt"
    CSV = "header 'false'"

    start = SailDelta.start
    close = SailDelta.close


if __name__ == "__main__":
    run(SailHive)
