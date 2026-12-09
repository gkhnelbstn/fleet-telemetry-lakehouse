"""Table maintenance: OPTIMIZE (liquid clustering), VACUUM, and a time-travel check.

Streaming writes many small files. OPTIMIZE compacts them and clusters by the table's
CLUSTER BY keys; VACUUM removes files that no version within the retention window needs.
The time-travel check reads the first data version of each silver table next to the
latest one, which is what you would do to audit a load or to roll one back with RESTORE.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from fleet_lakehouse.config import Settings
from fleet_lakehouse.tables import ALL_TABLES, SILVER_POSITIONS, SILVER_STOP_EVENTS, name

RETAIN_HOURS = 168


def run(spark: SparkSession, settings: Settings) -> None:
    for key in ALL_TABLES:
        table = name(settings, key)
        before = spark.sql(f"DESCRIBE DETAIL {table}").first().numFiles
        spark.sql(f"OPTIMIZE {table}")
        after = spark.sql(f"DESCRIBE DETAIL {table}").first().numFiles
        spark.sql(f"VACUUM {table} RETAIN {RETAIN_HOURS} HOURS")
        print(f"  {table:<28} files {before:>4} -> {after:>4}", flush=True)

    for key in (SILVER_POSITIONS, SILVER_STOP_EVENTS):
        table = name(settings, key)
        history = spark.sql(f"DESCRIBE HISTORY {table}").select("version", "operation").collect()
        writes = [h.version for h in history if h.operation == "MERGE"]
        if not writes:
            continue
        first = min(writes)
        rows_then = spark.sql(f"SELECT count(*) FROM {table} VERSION AS OF {first}").first()[0]
        rows_now = spark.sql(f"SELECT count(*) FROM {table}").first()[0]
        ops = ", ".join(sorted({h.operation for h in history}))
        print(
            f"  {table}: {len(history)} versions ({ops}); rows at v{first}: {rows_then:,}, "
            f"now: {rows_now:,}",
            flush=True,
        )
