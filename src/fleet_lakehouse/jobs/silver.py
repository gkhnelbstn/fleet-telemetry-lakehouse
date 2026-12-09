"""Silver: parse, validate and de-duplicate HFP messages into typed Delta tables.

A stream over the bronze Delta table, with ``foreachBatch``. Each micro-batch:

1. parses the payload. HFP wraps each event in an object with one key, the event type
   (``{"VP": {...}}``, ``{"DEP": {...}}``), so the payload is read as a map and unwrapped;
   the transport mode comes from the MQTT topic;
2. checks each event against ``RULES``. An event that fails any rule goes to
   ``silver.quarantine`` with the names of the rules it failed; nothing is dropped silently;
3. de-duplicates on ``event_id`` (event type, operator, vehicle and the vehicle's own
   timestamp) inside the batch, then MERGEs into the silver table insert-only, so a message
   replayed from Kafka, or recorded twice, is a no-op.

Positions (VP) go to ``silver.vehicle_positions``; arrivals, departures, door and pass-by
events go to ``silver.stop_events``.
"""

from __future__ import annotations

from collections.abc import Callable

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQuery

from fleet_lakehouse.config import Settings
from fleet_lakehouse.tables import (
    BRONZE_HFP,
    SILVER_POSITIONS,
    SILVER_QUARANTINE,
    SILVER_STOP_EVENTS,
    name,
)

STOP_EVENT_TYPES = ("ARR", "DEP", "ARS", "PDE", "PAS", "DOO", "DOC")

# The HFP v2 payload. Fields an event type does not have arrive as null.
HFP_FIELDS = T.StructType(
    [
        T.StructField("desi", T.StringType()),
        T.StructField("dir", T.StringType()),
        T.StructField("oper", T.IntegerType()),
        T.StructField("veh", T.IntegerType()),
        T.StructField("tst", T.StringType()),
        T.StructField("tsi", T.LongType()),
        T.StructField("spd", T.DoubleType()),
        T.StructField("hdg", T.IntegerType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("long", T.DoubleType()),
        T.StructField("acc", T.DoubleType()),
        T.StructField("dl", T.IntegerType()),
        T.StructField("odo", T.IntegerType()),
        T.StructField("drst", T.IntegerType()),
        T.StructField("oday", T.StringType()),
        T.StructField("jrn", T.IntegerType()),
        T.StructField("line", T.IntegerType()),
        T.StructField("start", T.StringType()),
        T.StructField("loc", T.StringType()),
        T.StructField("stop", T.StringType()),
        T.StructField("route", T.StringType()),
        T.StructField("occu", T.IntegerType()),
        T.StructField("ttarr", T.StringType()),
        T.StructField("ttdep", T.StringType()),
    ]
)
PAYLOAD = T.MapType(T.StringType(), HFP_FIELDS)

Rule = tuple[str, Callable[[], Column]]

# Helsinki region bounding box, generous: a position outside it is a bad fix.
_LAT, _LON = (59.5, 61.5), (22.5, 27.0)

RULES: list[Rule] = [
    ("unparseable_payload", lambda: F.col("e").isNull()),
    ("unknown_event_type", lambda: ~F.col("event_type").isin("VP", *STOP_EVENT_TYPES)),
    ("missing_vehicle", lambda: F.col("e.oper").isNull() | F.col("e.veh").isNull()),
    ("invalid_tst", lambda: F.col("event_ts").isNull()),
    (
        "missing_journey",
        lambda: F.col("e.route").isNull() | F.col("e.oday").isNull() | F.col("e.start").isNull(),
    ),
    # A position without a GPS fix (loc = N/A) is no use in the position table.
    (
        "missing_position",
        lambda: (
            (F.col("event_type") == "VP")
            & ~F.coalesce(
                F.col("e.lat").between(*_LAT) & F.col("e.long").between(*_LON), F.lit(False)
            )
        ),
    ),
    ("invalid_speed", lambda: F.coalesce(~F.col("e.spd").between(0, 40), F.lit(False))),
    (
        "missing_stop",
        lambda: F.col("event_type").isin(*STOP_EVENT_TYPES) & F.col("e.stop").isNull(),
    ),
]


def parse(bronze: DataFrame) -> DataFrame:
    """Unwrap ``{"TYPE": {...}}`` and add ``dq_errors``: the rules each event fails."""
    parsed = (
        bronze.withColumn("m", F.from_json("payload", PAYLOAD))
        .withColumn(
            "event_type", F.when(F.size("m") == 1, F.upper(F.element_at(F.map_keys("m"), 1)))
        )
        .withColumn("e", F.when(F.size("m") == 1, F.element_at(F.map_values("m"), 1)))
        .withColumn("event_ts", F.try_to_timestamp(F.col("e.tst")))
    )
    checks = [F.when(F.coalesce(test(), F.lit(True)), F.lit(rule)) for rule, test in RULES]
    return parsed.withColumn("dq_errors", F.array_compact(F.array(*checks)))


def to_silver(valid: DataFrame) -> DataFrame:
    """Typed silver columns from parsed, valid events; one row per event_id."""

    def e(field: str) -> Column:
        return F.col(f"e.{field}")

    rows = valid.select(
        F.sha2(F.concat_ws("|", "event_type", e("oper"), e("veh"), e("tst")), 256).alias(
            "event_id"
        ),
        "event_type",
        "event_ts",
        F.to_date("event_ts").alias("event_date"),
        F.split("mqtt_topic", "/").getItem(6).alias("transport_mode"),
        e("oper").alias("operator_id"),
        e("veh").alias("vehicle_number"),
        F.concat_ws("/", e("oper"), e("veh")).alias("vehicle_id"),
        e("route").alias("route_id"),
        e("desi").alias("route_name"),
        F.expr("try_cast(e.dir AS INT)").alias("direction_id"),
        F.to_date(e("oday")).alias("operating_day"),
        e("start").alias("journey_start_time"),
        F.concat_ws("|", e("oday"), e("route"), e("dir"), e("start")).alias("journey_id"),
        e("stop").alias("stop_id"),
        e("lat").alias("lat"),
        e("long").alias("lon"),
        e("spd").alias("speed_ms"),
        e("hdg").alias("heading_deg"),
        e("dl").alias("schedule_offset_s"),
        (-e("dl")).alias("delay_s"),
        e("odo").alias("odometer_m"),
        (e("drst") == 1).alias("doors_open"),
        e("occu").alias("occupancy"),
        e("loc").alias("location_source"),
        "received_at",
        "ingest_ts",
        F.try_to_timestamp(e("ttarr")).alias("scheduled_arrival_ts"),
        F.try_to_timestamp(e("ttdep")).alias("scheduled_departure_ts"),
    )
    first_seen = Window.partitionBy("event_id").orderBy("ingest_ts", "received_at")
    return rows.withColumn("_rn", F.row_number().over(first_seen)).where("_rn = 1").drop("_rn")


def _merge_insert_only(spark: SparkSession, table: str, rows: DataFrame) -> None:
    (
        DeltaTable.forName(spark, table)
        .alias("t")
        .merge(rows.alias("s"), "t.event_date = s.event_date AND t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )


def make_batch_handler(spark: SparkSession, settings: Settings):
    positions_table = name(settings, SILVER_POSITIONS)
    stop_events_table = name(settings, SILVER_STOP_EVENTS)
    position_cols = spark.table(positions_table).columns

    def handle(batch: DataFrame, batch_id: int) -> None:
        parsed = parse(batch).persist()
        try:
            good = to_silver(parsed.where(F.size("dq_errors") == 0)).persist()
            _merge_insert_only(
                spark, positions_table, good.where("event_type = 'VP'").select(*position_cols)
            )
            _merge_insert_only(spark, stop_events_table, good.where("event_type != 'VP'"))
            good.unpersist()
            (
                parsed.where(F.size("dq_errors") > 0)
                .select("mqtt_topic", "payload", "dq_errors", "received_at", "ingest_ts")
                .withColumn("quarantined_at", F.current_timestamp())
                .withColumn("silver_batch_id", F.lit(batch_id).cast("bigint"))
                .write.format("delta")
                .mode("append")
                .saveAsTable(name(settings, SILVER_QUARANTINE))
            )
        finally:
            parsed.unpersist()

    return handle


def start(spark: SparkSession, settings: Settings, continuous: bool = False) -> StreamingQuery:
    stream = spark.readStream.option("maxFilesPerTrigger", 50).table(name(settings, BRONZE_HFP))
    writer = (
        stream.writeStream.queryName("silver_hfp")
        .foreachBatch(make_batch_handler(spark, settings))
        .option("checkpointLocation", settings.checkpoint("silver_hfp"))
    )
    trigger = {"processingTime": "30 seconds"} if continuous else {"availableNow": True}
    return writer.trigger(**trigger).start()


def run(spark: SparkSession, settings: Settings) -> None:
    """Process everything available now, then stop."""
    start(spark, settings, continuous=False).awaitTermination()
