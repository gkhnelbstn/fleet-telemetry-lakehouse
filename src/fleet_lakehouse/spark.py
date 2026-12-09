"""One place that builds the SparkSession, so every job and dbt see the same lakehouse."""

from __future__ import annotations

import os
import re
from pathlib import Path

from pyspark.sql import SparkSession

from fleet_lakehouse.config import Settings

IVY_DIR = os.environ.get("SPARK_IVY_DIR", os.path.expanduser("~/.ivy2.5.2"))


def _hadoop_version() -> str:
    """The Hadoop version bundled with pip-installed PySpark (hadoop-aws must match it)."""
    import pyspark

    jars = Path(pyspark.__file__).parent / "jars"
    for jar in jars.glob("hadoop-client-api-*.jar"):
        match = re.search(r"hadoop-client-api-(\d+\.\d+\.\d+)\.jar", jar.name)
        if match:
            return match.group(1)
    raise RuntimeError(f"Could not find the Hadoop version in {jars}")


def extra_packages(settings: Settings) -> list[str]:
    import pyspark

    scala = "2.13"
    packages = [f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{pyspark.__version__}"]
    if settings.uses_s3:
        packages.append(f"org.apache.hadoop:hadoop-aws:{_hadoop_version()}")
    return packages


def spark_conf(settings: Settings) -> dict[str, str]:
    """Spark settings shared by the jobs and by dbt's session (see dbt/profiles.yml)."""
    metastore = settings.metastore_dir
    warehouse = (
        f"{settings.lakehouse_root}/warehouse"
        if settings.lakehouse_root
        else f"{metastore}/warehouse"
    )
    conf = {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.warehouse.dir": warehouse,
        "spark.sql.shuffle.partitions": os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"),
        "spark.driver.memory": os.environ.get("SPARK_DRIVER_MEMORY", "3g"),
        "spark.sql.session.timeZone": "UTC",
        "spark.ui.showConsoleProgress": "false",
        # Embedded Derby metastore: table names survive between jobs and dbt runs.
        "spark.hadoop.javax.jdo.option.ConnectionURL": (
            f"jdbc:derby:;databaseName={metastore}/metastore_db;create=true"
        ),
        "spark.driver.extraJavaOptions": f"-Dderby.system.home={metastore}",
        "spark.databricks.delta.schema.autoMerge.enabled": "true",
        "spark.jars.ivy": IVY_DIR,
        # For the in-process Thrift server that dbt v2 connects to (jobs/gold.py). These are
        # read once, when the Hive client starts, so they belong here and not in spark.conf.
        "spark.hadoop.hive.server2.authentication": "NOSASL",
        "spark.hadoop.hive.server2.thrift.port": os.environ.get("SPARK_THRIFT_PORT", "10000"),
        "spark.hadoop.hive.server2.thrift.bind.host": os.environ.get(
            "SPARK_THRIFT_BIND", "0.0.0.0"
        ),
    }
    # Jars from spark.jars.packages are only visible to the session's own class loader. The
    # Thrift server (used by dbt v2) runs SQL on threads that do not see that loader, so the
    # Delta jars also go on the driver class path (only those: the rest would shadow Spark's
    # own Jackson). They exist after the first run: at image build in Docker, after the
    # warm-up step in CI.
    delta_jars = sorted(Path(IVY_DIR, "jars").glob("io.delta_*.jar"))
    if delta_jars:
        conf["spark.driver.extraClassPath"] = os.pathsep.join(j.as_posix() for j in delta_jars)
    if settings.uses_s3:
        conf.update(
            {
                "spark.hadoop.fs.s3a.endpoint": settings.s3_endpoint or "",
                "spark.hadoop.fs.s3a.path.style.access": "true",
                "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
                "spark.hadoop.fs.s3a.access.key": settings.s3_access_key or "",
                "spark.hadoop.fs.s3a.secret.key": settings.s3_secret_key or "",
                "spark.hadoop.fs.s3a.aws.credentials.provider": (
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
                ),
                "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
                "spark.hadoop.fs.s3a.change.detection.mode": "none",
            }
        )
    return conf


def get_spark(settings: Settings, app_name: str = "fleet-lakehouse") -> SparkSession:
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        # On Databricks the session, Delta and Unity Catalog are already configured.
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    Path(settings.metastore_dir).mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .enableHiveSupport()
    )
    for key, value in spark_conf(settings).items():
        builder = builder.config(key, value)
    builder = configure_spark_with_delta_pip(builder, extra_packages=extra_packages(settings))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


if __name__ == "__main__":
    # Build a session once so spark.jars.packages are resolved into the Ivy cache
    # (used at image build time).
    session = get_spark(Settings.from_env(), "warmup")
    print("Spark", session.version, "ready; packages:", extra_packages(Settings.from_env()))
    session.stop()
