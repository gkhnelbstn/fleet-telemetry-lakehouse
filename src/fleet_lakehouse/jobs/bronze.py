"""Bronze: land every HFP message as received, from Kafka (live) or from recorded files.

Spark Structured Streaming with a checkpoint, so each message lands exactly once even if the
job is stopped and started again. ``availableNow`` processes what is there and stops (what a
scheduler wants); ``--continuous`` keeps the stream running with a processing-time trigger.

Bronze keeps the raw MQTT topic and JSON payload. Nothing is parsed or dropped here, so any
silver rule can be changed later and re-run over the full history.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQuery

from fleet_lakehouse.config import HFP_TOPIC, Settings
from fleet_lakehouse.tables import BRONZE_HFP, name

_ENVELOPE = T.StructType(
    [
        T.StructField("mqtt_topic", T.StringType()),
        T.StructField("received_at", T.StringType()),
        T.StructField("payload", T.StringType()),
    ]
)


def _header(key: str):
    """The value of one Kafka header, as a string."""
    match = F.filter("headers", lambda h: h["key"] == key)
    return F.element_at(match, 1)["value"].cast("string")


def read_kafka(spark: SparkSession, settings: Settings) -> DataFrame:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", HFP_TOPIC)
        .option("startingOffsets", "earliest")
        .option("includeHeaders", "true")
        .option("maxOffsetsPerTrigger", 200_000)
        .option("failOnDataLoss", "false")
        .load()
    )
    return raw.select(
        _header("mqtt_topic").alias("mqtt_topic"),
        F.col("value").cast("string").alias("payload"),
        F.coalesce(F.try_to_timestamp(_header("received_at")), F.col("timestamp")).alias(
            "received_at"
        ),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.lit(None).cast("string").alias("source_file"),
    )


def read_files(spark: SparkSession, settings: Settings) -> DataFrame:
    """Recorded files: ``<landing>/hfp/<minute>.jsonl[.gz]``, one envelope per line. A line
    that is not a valid envelope still lands, with the whole line as the payload."""
    raw = (
        spark.readStream.format("text")
        .option("maxFilesPerTrigger", 10)
        .load(f"{settings.landing_dir}/hfp/")
    )
    env = F.from_json("value", _ENVELOPE)
    return (
        raw.where(F.length("value") > 0)
        .withColumn("env", env)
        .select(
            F.col("env.mqtt_topic").alias("mqtt_topic"),
            F.coalesce(F.col("env.payload"), F.col("value")).alias("payload"),
            F.try_to_timestamp(F.col("env.received_at")).alias("received_at"),
            F.lit(None).cast("int").alias("kafka_partition"),
            F.lit(None).cast("bigint").alias("kafka_offset"),
            F.col("_metadata.file_path").alias("source_file"),
        )
    )


def start(spark: SparkSession, settings: Settings, continuous: bool = False) -> StreamingQuery:
    source = read_kafka if settings.source == "kafka" else read_files
    events = (
        source(spark, settings)
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("ingest_date", F.to_date("ingest_ts"))
    )
    writer = (
        events.writeStream.format("delta")
        .queryName("bronze_hfp")
        .outputMode("append")
        .option("checkpointLocation", settings.checkpoint("bronze_hfp"))
    )
    trigger = {"processingTime": "15 seconds"} if continuous else {"availableNow": True}
    return writer.trigger(**trigger).toTable(name(settings, BRONZE_HFP))


def run(spark: SparkSession, settings: Settings) -> None:
    """Process everything available now, then stop."""
    start(spark, settings, continuous=False).awaitTermination()
