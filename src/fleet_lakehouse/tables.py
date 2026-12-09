"""Delta table definitions for the bronze, silver and streaming gold tables.

Tables are created up front with explicit DDL, so the schema, clustering and table
properties live in code review rather than being inferred from the first micro-batch.
The batch gold models are defined in dbt/.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from fleet_lakehouse.config import Settings

BRONZE_HFP = ("bronze", "hfp_raw")
BRONZE_GTFS_STOPS = ("bronze", "gtfs_stops_raw")
BRONZE_GTFS_ROUTES = ("bronze", "gtfs_routes_raw")
SILVER_POSITIONS = ("silver", "vehicle_positions")
SILVER_STOP_EVENTS = ("silver", "stop_events")
SILVER_QUARANTINE = ("silver", "quarantine")
SILVER_STOPS = ("silver", "stops")
SILVER_ROUTES = ("silver", "routes")
GOLD_ROUTE_DELAY_5MIN = ("gold", "route_delay_5min")

# Columns every parsed HFP event has, in silver.
_HFP_COMMON = """
        event_id STRING NOT NULL COMMENT 'sha256 of event type, operator, vehicle and tst',
        event_type STRING NOT NULL COMMENT 'HFP event type, upper case: VP, ARR, DEP, ...',
        event_ts TIMESTAMP NOT NULL COMMENT 'tst: when the vehicle recorded the event (UTC)',
        event_date DATE NOT NULL,
        transport_mode STRING,
        operator_id INT NOT NULL,
        vehicle_number INT NOT NULL,
        vehicle_id STRING NOT NULL COMMENT 'operator/vehicle, unique in the fleet',
        route_id STRING NOT NULL COMMENT 'GTFS route_id',
        route_name STRING COMMENT 'desi: the number on the bus, e.g. 550',
        direction_id INT,
        operating_day DATE NOT NULL,
        journey_start_time STRING COMMENT 'scheduled start, HH:mm local time (can pass 24:00)',
        journey_id STRING NOT NULL COMMENT 'operating_day|route|direction|start time',
        stop_id STRING COMMENT 'GTFS stop_id, when the event is at or near a stop',
        lat DOUBLE,
        lon DOUBLE,
        speed_ms DOUBLE,
        heading_deg INT,
        schedule_offset_s INT COMMENT 'dl as sent: positive = ahead of schedule',
        delay_s INT COMMENT '-dl: positive = behind schedule',
        odometer_m INT,
        doors_open BOOLEAN,
        occupancy INT,
        location_source STRING,
        received_at TIMESTAMP,
        ingest_ts TIMESTAMP NOT NULL
"""

_COLUMNS = {
    BRONZE_HFP: """
        mqtt_topic STRING,
        payload STRING,
        received_at TIMESTAMP,
        kafka_partition INT,
        kafka_offset BIGINT,
        source_file STRING,
        ingest_ts TIMESTAMP NOT NULL,
        ingest_date DATE NOT NULL
    """,
    BRONZE_GTFS_STOPS: """
        stop_id STRING, stop_code STRING, stop_name STRING, stop_lat STRING, stop_lon STRING,
        zone_id STRING, location_type STRING, parent_station STRING, platform_code STRING,
        feed_date DATE NOT NULL, source_file STRING, ingest_ts TIMESTAMP NOT NULL
    """,
    BRONZE_GTFS_ROUTES: """
        route_id STRING, agency_id STRING, route_short_name STRING, route_long_name STRING,
        route_type STRING, feed_date DATE NOT NULL, source_file STRING,
        ingest_ts TIMESTAMP NOT NULL
    """,
    SILVER_POSITIONS: _HFP_COMMON,
    SILVER_STOP_EVENTS: _HFP_COMMON
    + """,
        scheduled_arrival_ts TIMESTAMP COMMENT 'ttarr: timetable arrival at stop_id',
        scheduled_departure_ts TIMESTAMP COMMENT 'ttdep: timetable departure from stop_id'
    """,
    SILVER_QUARANTINE: """
        mqtt_topic STRING,
        payload STRING,
        dq_errors ARRAY<STRING> NOT NULL,
        received_at TIMESTAMP,
        ingest_ts TIMESTAMP NOT NULL,
        quarantined_at TIMESTAMP NOT NULL,
        silver_batch_id BIGINT NOT NULL
    """,
    SILVER_STOPS: """
        stop_id STRING NOT NULL, stop_code STRING, stop_name STRING, lat DOUBLE, lon DOUBLE,
        zone_id STRING, parent_station STRING, platform_code STRING, feed_date DATE NOT NULL,
        updated_at TIMESTAMP NOT NULL
    """,
    SILVER_ROUTES: """
        route_id STRING NOT NULL, route_short_name STRING, route_long_name STRING,
        route_type INT, feed_date DATE NOT NULL, updated_at TIMESTAMP NOT NULL
    """,
    GOLD_ROUTE_DELAY_5MIN: """
        route_id STRING NOT NULL,
        direction_id INT,
        window_start TIMESTAMP NOT NULL,
        window_end TIMESTAMP NOT NULL,
        vehicles BIGINT,
        positions BIGINT,
        avg_delay_s DOUBLE,
        p90_delay_s DOUBLE,
        share_over_3min_late DOUBLE,
        avg_speed_kmh DOUBLE
    """,
}

# Liquid clustering instead of Hive-style partitions: no small-file problem per day, and
# the same DDL works on Databricks.
_CLUSTER_BY = {
    BRONZE_HFP: "ingest_date",
    SILVER_POSITIONS: "event_date, route_id",
    SILVER_STOP_EVENTS: "event_date, route_id",
    GOLD_ROUTE_DELAY_5MIN: "window_start, route_id",
}

_COMMENTS = {
    BRONZE_HFP: "HSL HFP messages exactly as received (MQTT topic + raw JSON). Append only.",
    BRONZE_GTFS_STOPS: "stops.txt rows of every HSL GTFS feed loaded. Append only.",
    BRONZE_GTFS_ROUTES: "routes.txt rows of every HSL GTFS feed loaded. Append only.",
    SILVER_POSITIONS: "Validated, de-duplicated vehicle positions (VP). One row per event_id.",
    SILVER_STOP_EVENTS: "Validated, de-duplicated stop and door events. One row per event_id.",
    SILVER_QUARANTINE: "HFP messages that failed a silver rule, with the rules they failed.",
    SILVER_STOPS: "Current HSL stops (GTFS), upserted on stop_id.",
    SILVER_ROUTES: "Current HSL routes (GTFS), upserted on route_id.",
    GOLD_ROUTE_DELAY_5MIN: "Live 5-minute delay per route and direction (streaming, watermark).",
}

ALL_TABLES = tuple(_COLUMNS)


def create_tables(spark: SparkSession, settings: Settings) -> None:
    for layer in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {settings.schema(layer)}")
    for key, columns in _COLUMNS.items():
        layer, table = key
        cluster = f"CLUSTER BY ({_CLUSTER_BY[key]})" if key in _CLUSTER_BY else ""
        location = settings.location(layer, table)
        append_only = "true" if layer == "bronze" else "false"
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {settings.table(layer, table)} ({columns})
            USING DELTA
            {cluster}
            COMMENT '{_COMMENTS[key]}'
            {f"LOCATION '{location}'" if location else ""}
            TBLPROPERTIES ('delta.appendOnly' = '{append_only}')
            """
        )


def name(settings: Settings, key: tuple[str, str]) -> str:
    return settings.table(*key)
