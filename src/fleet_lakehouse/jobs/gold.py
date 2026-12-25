"""Gold: run the dbt project with dbt v2 (the Rust-based engine) on Spark.

dbt v2 talks to Spark over the HiveServer2 Thrift protocol; it has no in-process "session"
mode like the old Python adapter. Rather than run a second Spark application with its own
metastore, this step starts Spark's Thrift server *inside the current SparkSession*
(``HiveThriftServer2.startWithContext``), runs the ``dbt`` binary against it, and stops it.
dbt therefore sees exactly the catalog, Delta settings and S3 credentials the jobs use.

On Databricks the same models run with ``--target databricks`` against a SQL warehouse.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time

from pyspark.sql import SparkSession

from fleet_lakehouse.config import PROJECT_ROOT, Settings

DBT_DIR = PROJECT_ROOT / "dbt"
THRIFT_PORT = int(os.environ.get("SPARK_THRIFT_PORT", "10000"))


def start_thrift_server(spark: SparkSession, port: int = THRIFT_PORT):
    """Expose this SparkSession over JDBC/Thrift on ``port``; returns the server.

    Port, bind address and NOSASL authentication are set when the session is built
    (``spark.hadoop.hive.server2.*`` in spark.py)."""
    jvm = spark.sparkContext._jvm
    server = jvm.org.apache.spark.sql.hive.thriftserver.HiveThriftServer2.startWithContext(
        spark._jsparkSession.sqlContext()
    )
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return server
        time.sleep(0.5)
    raise RuntimeError(f"Spark Thrift server did not open port {port}")


def dbt_binary() -> str:
    found = os.environ.get("DBT_BIN") or shutil.which("dbt")
    if not found:
        raise RuntimeError("dbt v2 is not on PATH: `uv tool install dbt` (see docs/details.md)")
    return found


def run_dbt(command: str = "build", extra_args: list[str] | None = None) -> bool:
    env = {
        **os.environ,
        "SPARK_THRIFT_HOST": "127.0.0.1",
        "SPARK_THRIFT_PORT": str(THRIFT_PORT),
        # dbt v2 ships the Apache Spark adapter as experimental (beta); it has to be enabled
        # explicitly. The Databricks target does not need this.
        "DBT_ALLOW_EXPERIMENTAL_ADAPTERS": "true",
    }
    args = [
        dbt_binary(),
        command,
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
        "--target",
        os.environ.get("DBT_TARGET", "local"),
        *(extra_args or []),
    ]
    print("    $", " ".join(args[1:]), flush=True)
    return subprocess.run(args, env=env, cwd=DBT_DIR, check=False).returncode == 0


def run(
    spark: SparkSession,
    settings: Settings,
    command: str = "build",
    extra_args: list[str] | None = None,
) -> bool:
    del settings  # dbt reaches the lakehouse through the Thrift server
    server = start_thrift_server(spark)
    try:
        return run_dbt(command, extra_args)
    finally:
        server.stop()


def serve(spark: SparkSession) -> None:
    """Keep the Thrift server up (for a SQL client, Superset or ad-hoc dbt runs)."""
    start_thrift_server(spark)
    print(f"    Spark Thrift server on :{THRIFT_PORT} (NOSASL). Ctrl+C to stop.", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass
