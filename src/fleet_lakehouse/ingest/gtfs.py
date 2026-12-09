"""Batch ingest: HSL's GTFS timetable feed, for stop and route names and positions.

HSL publishes the whole network as GTFS once a day (about 90 MB zipped). Only
``stops.txt`` and ``routes.txt`` are needed to put names on the HFP stop and route ids,
so only those two are extracted, into ``<landing>/gtfs/<feed date>/``.

The Spark side appends the rows to bronze (keeping every feed loaded) and upserts the
current version into ``silver.stops`` / ``silver.routes`` with a Delta MERGE.

Data: Helsinki Region Transport (HSL), https://hsl.fi/en/hsl/open-data, CC BY 4.0.
"""

from __future__ import annotations

import shutil
import urllib.request
import zipfile
from datetime import UTC, date, datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fleet_lakehouse.config import Settings
from fleet_lakehouse.tables import (
    BRONZE_GTFS_ROUTES,
    BRONZE_GTFS_STOPS,
    SILVER_ROUTES,
    SILVER_STOPS,
    name,
)

GTFS_URL = "https://infopalvelut.storage.hsldev.com/gtfs/hsl.zip"
FILES = ("stops.txt", "routes.txt")


def download(landing_dir: str, url: str = GTFS_URL, feed_date: date | None = None) -> Path:
    """Fetch the feed and extract the files we use. Skips the download if already done."""
    feed_date = feed_date or datetime.now(UTC).date()
    target = Path(landing_dir) / "gtfs" / feed_date.isoformat()
    if all((target / f).exists() for f in FILES):
        print(f"    GTFS for {feed_date} already in {target}")
        return target
    target.mkdir(parents=True, exist_ok=True)
    zip_path = target / "hsl.zip.part"
    print(f"    downloading {url}")
    with urllib.request.urlopen(url, timeout=120) as resp, open(zip_path, "wb") as out:
        shutil.copyfileobj(resp, out, length=1 << 20)
    with zipfile.ZipFile(zip_path) as zf:
        for f in FILES:
            with zf.open(f) as src, open(target / f, "wb") as dst:
                shutil.copyfileobj(src, dst)
    zip_path.unlink()
    return target


def copy_fixture(fixture_dir: Path, landing_dir: str, feed_date: date) -> Path:
    target = Path(landing_dir) / "gtfs" / feed_date.isoformat()
    target.mkdir(parents=True, exist_ok=True)
    for f in FILES:
        shutil.copyfile(fixture_dir / f, target / f)
    return target


def _read_csv(spark: SparkSession, path: Path, columns: list[str], feed_date: date) -> DataFrame:
    df = spark.read.option("header", True).option("encoding", "UTF-8").csv(path.as_posix())
    cols = [F.col(c) if c in df.columns else F.lit(None).cast("string").alias(c) for c in columns]
    return df.select(
        *cols,
        F.lit(feed_date).alias("feed_date"),
        F.col("_metadata.file_path").alias("source_file"),
        F.current_timestamp().alias("ingest_ts"),
    )


def _upsert(spark: SparkSession, table: str, rows: DataFrame, key: str) -> None:
    (
        DeltaTable.forName(spark, table)
        .alias("t")
        .merge(rows.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll(condition="s.feed_date >= t.feed_date")
        .whenNotMatchedInsertAll()
        .execute()
    )


def load(spark: SparkSession, settings: Settings, feed_dir: Path) -> dict[str, int]:
    feed_date = date.fromisoformat(feed_dir.name)
    stops = _read_csv(
        spark,
        feed_dir / "stops.txt",
        [
            "stop_id",
            "stop_code",
            "stop_name",
            "stop_lat",
            "stop_lon",
            "zone_id",
            "location_type",
            "parent_station",
            "platform_code",
        ],
        feed_date,
    )
    routes = _read_csv(
        spark,
        feed_dir / "routes.txt",
        ["route_id", "agency_id", "route_short_name", "route_long_name", "route_type"],
        feed_date,
    )
    stops.write.format("delta").mode("append").saveAsTable(name(settings, BRONZE_GTFS_STOPS))
    routes.write.format("delta").mode("append").saveAsTable(name(settings, BRONZE_GTFS_ROUTES))

    now = F.current_timestamp()
    _upsert(
        spark,
        name(settings, SILVER_STOPS),
        stops.where("stop_id IS NOT NULL")
        .select(
            "stop_id",
            "stop_code",
            "stop_name",
            F.col("stop_lat").cast("double").alias("lat"),
            F.col("stop_lon").cast("double").alias("lon"),
            "zone_id",
            "parent_station",
            "platform_code",
            "feed_date",
            now.alias("updated_at"),
        )
        .dropDuplicates(["stop_id"]),
        "stop_id",
    )
    _upsert(
        spark,
        name(settings, SILVER_ROUTES),
        routes.where("route_id IS NOT NULL")
        .select(
            "route_id",
            "route_short_name",
            "route_long_name",
            F.expr("try_cast(route_type AS INT)").alias("route_type"),
            "feed_date",
            now.alias("updated_at"),
        )
        .dropDuplicates(["route_id"]),
        "route_id",
    )
    return {
        "stops": spark.table(name(settings, SILVER_STOPS)).count(),
        "routes": spark.table(name(settings, SILVER_ROUTES)).count(),
    }
