"""Streaming gold: live 5-minute delay per route and direction, with an event-time watermark.

This is the near-real-time path. It reads silver vehicle positions as a stream, groups them
into 5-minute event-time windows per route and direction, and appends each window once the
watermark (10 minutes behind the latest position seen) has passed it. A position that
arrives more than 10 minutes late is not counted here; it is still in silver, and the batch
models in dbt include it. That is the usual trade: a fast view that is final after
10 minutes, and a complete view rebuilt on a schedule.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from fleet_lakehouse.config import Settings
from fleet_lakehouse.tables import GOLD_ROUTE_DELAY_5MIN, SILVER_POSITIONS, name

WATERMARK = "10 minutes"
WINDOW = "5 minutes"


def start(spark: SparkSession, settings: Settings, continuous: bool = False) -> StreamingQuery:
    positions = (
        spark.readStream.option("skipChangeCommits", "true")
        .table(name(settings, SILVER_POSITIONS))
        .withWatermark("event_ts", WATERMARK)
    )
    delay = (
        positions.groupBy("route_id", "direction_id", F.window("event_ts", WINDOW).alias("w"))
        .agg(
            F.approx_count_distinct("vehicle_id").alias("vehicles"),
            F.count("*").alias("positions"),
            F.round(F.avg("delay_s"), 1).alias("avg_delay_s"),
            F.percentile_approx("delay_s", 0.9).cast("double").alias("p90_delay_s"),
            F.round(F.avg(F.when(F.col("delay_s") > 180, 1.0).otherwise(0.0)), 3).alias(
                "share_over_3min_late"
            ),
            F.round(F.avg("speed_ms") * 3.6, 1).alias("avg_speed_kmh"),
        )
        .select(
            "route_id",
            "direction_id",
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "vehicles",
            "positions",
            "avg_delay_s",
            "p90_delay_s",
            "share_over_3min_late",
            "avg_speed_kmh",
        )
    )
    writer = (
        delay.writeStream.format("delta")
        .queryName("gold_route_delay_5min")
        .outputMode("append")
        .option("checkpointLocation", settings.checkpoint("gold_route_delay_5min"))
    )
    trigger = {"processingTime": "30 seconds"} if continuous else {"availableNow": True}
    return writer.trigger(**trigger).toTable(name(settings, GOLD_ROUTE_DELAY_5MIN))


def run(spark: SparkSession, settings: Settings) -> None:
    """Process everything available now, then stop."""
    start(spark, settings, continuous=False).awaitTermination()
