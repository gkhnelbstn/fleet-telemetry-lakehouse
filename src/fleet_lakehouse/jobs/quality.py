"""Quality gate across the layers: run after silver and dbt; a failed check fails the run.

dbt tests check the gold models. These checks look at the lakehouse as a whole: did
silver keep what bronze received, is silver free of duplicates, is the quarantine rate
normal, do the HFP stop ids resolve to GTFS stops, and (live mode) is the data fresh.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession

from fleet_lakehouse.config import Settings
from fleet_lakehouse.tables import (
    BRONZE_HFP,
    SILVER_POSITIONS,
    SILVER_QUARANTINE,
    SILVER_STOP_EVENTS,
    SILVER_STOPS,
    name,
)

MAX_QUARANTINE_RATE = 0.05
MIN_STOP_COVERAGE = 0.95


@dataclass
class Check:
    name: str
    passed: bool
    detail: str


def run_checks(
    spark: SparkSession, settings: Settings, max_lag_minutes: int | None = None
) -> list[Check]:
    bronze, positions, stop_events, quarantine, stops = (
        name(settings, t)
        for t in (BRONZE_HFP, SILVER_POSITIONS, SILVER_STOP_EVENTS, SILVER_QUARANTINE, SILVER_STOPS)
    )

    def one(sql: str):
        return spark.sql(sql).collect()[0]

    b = one(
        f"SELECT count(*) AS n, count(DISTINCT mqtt_topic, payload) AS distinct_msgs FROM {bronze}"
    )
    p = one(
        f"SELECT count(*) AS n, count(DISTINCT event_id) AS ids, max(event_ts) AS latest, "
        f"(unix_timestamp(current_timestamp()) - unix_timestamp(max(event_ts))) / 60 AS lag_min "
        f"FROM {positions}"
    )
    s = one(f"SELECT count(*) AS n, count(DISTINCT event_id) AS ids FROM {stop_events}")
    q = one(f"SELECT count(*) AS n FROM {quarantine}")
    cov = one(
        f"SELECT avg(CASE WHEN st.stop_id IS NOT NULL THEN 1.0 ELSE 0.0 END) AS share "
        f"FROM (SELECT DISTINCT stop_id FROM {stop_events}) e "
        f"LEFT JOIN {stops} st ON e.stop_id = st.stop_id"
    )

    silver_rows = p.n + s.n
    checks = [
        Check("bronze_not_empty", b.n > 0, f"{b.n:,} raw messages"),
        Check("silver_positions_unique", p.n == p.ids, f"{p.n:,} rows, {p.ids:,} distinct ids"),
        Check("silver_stop_events_unique", s.n == s.ids, f"{s.n:,} rows, {s.ids:,} distinct ids"),
        # Every distinct raw message is in silver or in quarantine. Replays collapse, and a
        # vehicle can re-send one event with changed fields, hence the 1% tolerance.
        Check(
            "bronze_accounted_for",
            silver_rows + q.n >= 0.99 * b.distinct_msgs,
            f"{b.distinct_msgs:,} distinct messages -> "
            f"{silver_rows:,} silver + {q.n:,} quarantined",
        ),
    ]
    rate = q.n / b.n if b.n else 0.0
    checks.append(
        Check(
            "quarantine_rate",
            rate <= MAX_QUARANTINE_RATE,
            f"{rate:.2%} of raw messages (limit {MAX_QUARANTINE_RATE:.0%})",
        )
    )
    share = float(cov.share or 0.0)
    checks.append(
        Check(
            "stops_resolve_to_gtfs",
            share >= MIN_STOP_COVERAGE,
            f"{share:.1%} of stop ids found in silver.stops",
        )
    )
    if max_lag_minutes is not None:
        lag = float(p.lag_min) if p.lag_min is not None else float("inf")
        checks.append(
            Check(
                "fresh_positions",
                lag <= max_lag_minutes,
                f"latest position {p.latest} ({lag:.0f} min ago)",
            )
        )
    return checks


def run(spark: SparkSession, settings: Settings, max_lag_minutes: int | None = None) -> bool:
    checks = run_checks(spark, settings, max_lag_minutes)
    width = max(len(c.name) for c in checks)
    for c in checks:
        print(f"  [{'PASS' if c.passed else 'FAIL'}] {c.name:<{width}}  {c.detail}", flush=True)
    return all(c.passed for c in checks)
