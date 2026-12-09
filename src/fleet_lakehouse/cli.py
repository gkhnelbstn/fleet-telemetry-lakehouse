"""``fleet-lakehouse``: one command per pipeline step, plus ``run-all`` and ``stream``."""

from __future__ import annotations

import argparse
import shutil
import sys
import time
from collections.abc import Callable
from datetime import date
from pathlib import Path

from fleet_lakehouse.config import PROJECT_ROOT, Settings

FIXTURES = PROJECT_ROOT / "tests" / "fixtures"
FIXTURE_FEED_DATE = date(2026, 12, 9)  # the day the HFP sample and the GTFS subset were taken


def _spark(settings: Settings, app: str):
    from fleet_lakehouse.spark import get_spark

    return get_spark(settings, app)


def _step(title: str, fn: Callable[[], object]) -> object:
    print(f"==> {title}", flush=True)
    t0 = time.perf_counter()
    result = fn()
    print(f"    done in {time.perf_counter() - t0:.1f}s", flush=True)
    return result


# -- ingest ----------------------------------------------------------------------------------
def cmd_ingest_live(args: argparse.Namespace, settings: Settings) -> int:
    from fleet_lakehouse.ingest.hfp import FileSink, HfpBridge, KafkaSink

    sink_kind = args.sink or ("kafka" if settings.source == "kafka" else "files")
    sink = (
        KafkaSink(settings.kafka_bootstrap_servers)
        if sink_kind == "kafka"
        else FileSink(settings.landing_dir, compress=args.gzip)
    )
    bridge = HfpBridge(
        sink,
        modes=tuple(args.modes.split(",")),
        vp_every_s=args.vp_every,
        routes=set(args.routes.split(",")) if args.routes else None,
    )
    print(f"    HSL HFP -> {sink_kind}; subscriptions: {bridge.subscriptions()}", flush=True)
    stats = bridge.run(duration_s=args.minutes * 60 if args.minutes else None)
    print(f"    stopped: {dict(stats)}")
    return 0


def cmd_replay_fixture(args: argparse.Namespace, settings: Settings) -> int:
    """Copy the recorded HFP sample into the landing folder, as if it had just arrived."""
    target = Path(settings.landing_dir) / "hfp"
    target.mkdir(parents=True, exist_ok=True)
    files = sorted((FIXTURES / "hfp").glob("*.jsonl.gz"))
    for f in files:
        shutil.copyfile(f, target / f.name)
    print(f"    {len(files)} recorded files -> {target}")
    return 0


def cmd_load_gtfs(args: argparse.Namespace, settings: Settings) -> int:
    from fleet_lakehouse.ingest import gtfs
    from fleet_lakehouse.tables import create_tables

    if args.fixture:
        feed_dir = gtfs.copy_fixture(FIXTURES / "gtfs", settings.landing_dir, FIXTURE_FEED_DATE)
    else:
        feed_dir = gtfs.download(settings.landing_dir)
    spark = _spark(settings, "gtfs")
    create_tables(spark, settings)
    print(f"    loaded {feed_dir.name}: {gtfs.load(spark, settings, feed_dir)}")
    return 0


# -- lakehouse steps ---------------------------------------------------------------------------
def cmd_init(args: argparse.Namespace, settings: Settings) -> int:
    from fleet_lakehouse.tables import create_tables

    create_tables(_spark(settings, "init"), settings)
    print(f"    tables ready under {settings.lakehouse_root or 'managed storage'}")
    return 0


def _stream_step(module_name: str):
    def cmd(args: argparse.Namespace, settings: Settings) -> int:
        import importlib

        from fleet_lakehouse.tables import create_tables

        module = importlib.import_module(f"fleet_lakehouse.jobs.{module_name}")
        spark = _spark(settings, module_name)
        create_tables(spark, settings)
        if args.continuous:
            module.start(spark, settings, continuous=True).awaitTermination()
        else:
            module.run(spark, settings)
        return 0

    return cmd


def cmd_gold(args: argparse.Namespace, settings: Settings) -> int:
    from fleet_lakehouse.jobs import gold

    spark = _spark(settings, "gold")
    return 0 if gold.run(spark, settings, args.dbt_command, args.dbt_args) else 1


def cmd_serve_sql(args: argparse.Namespace, settings: Settings) -> int:
    from fleet_lakehouse.jobs import gold

    gold.serve(_spark(settings, "thrift-server"))
    return 0


def cmd_check(args: argparse.Namespace, settings: Settings) -> int:
    from fleet_lakehouse.jobs import quality

    ok = quality.run(_spark(settings, "quality"), settings, args.max_lag_minutes)
    return 0 if ok else 1


def cmd_maintain(args: argparse.Namespace, settings: Settings) -> int:
    from fleet_lakehouse.jobs import maintenance

    maintenance.run(_spark(settings, "maintenance"), settings)
    return 0


def cmd_stream(args: argparse.Namespace, settings: Settings) -> int:
    """Bronze, silver and the live route-delay stream, all running continuously."""
    from fleet_lakehouse.jobs import activity, bronze, silver
    from fleet_lakehouse.tables import create_tables

    spark = _spark(settings, "streaming")
    create_tables(spark, settings)
    for job in (bronze, silver, activity):
        print(f"    started {job.start(spark, settings, continuous=True).name}", flush=True)
    spark.streams.awaitAnyTermination()
    return 0


def cmd_serve(args: argparse.Namespace, settings: Settings) -> int:
    """The lakehouse engine for docker compose: one Spark application that runs the three
    streams, reloads GTFS and runs table maintenance once a day, and serves SQL over Thrift
    for dbt v2 (Airflow) and SQL clients. One application owns the metastore, like one
    cluster would.

    Maintenance runs here rather than as a dbt operation because dbt v2's Spark adapter
    (beta) cannot read the struct that OPTIMIZE returns."""
    import threading

    from fleet_lakehouse.ingest import gtfs
    from fleet_lakehouse.jobs import activity, bronze, gold, maintenance, silver
    from fleet_lakehouse.tables import create_tables

    spark = _spark(settings, "lakehouse")
    create_tables(spark, settings)

    def refresh_gtfs() -> None:
        while True:
            try:
                feed = gtfs.download(settings.landing_dir)
                print(f"    GTFS {feed.name}: {gtfs.load(spark, settings, feed)}", flush=True)
            except Exception as exc:  # the streams must keep running if HSL's CDN is down
                print(f"    GTFS refresh failed, retrying in 1 h: {exc!r}", flush=True)
                time.sleep(3600)
                continue
            time.sleep(24 * 3600)

    def daily_maintenance() -> None:
        while True:
            time.sleep(24 * 3600)
            try:
                maintenance.run(spark, settings)
            except Exception as exc:
                print(f"    maintenance failed: {exc!r}", flush=True)

    threading.Thread(target=refresh_gtfs, name="gtfs-refresh", daemon=True).start()
    threading.Thread(target=daily_maintenance, name="maintenance", daemon=True).start()
    for job in (bronze, silver, activity):
        print(f"    started {job.start(spark, settings, continuous=True).name}", flush=True)
    gold.start_thrift_server(spark)
    print(f"    SQL endpoint: Spark Thrift on :{gold.THRIFT_PORT} (NOSASL)", flush=True)
    spark.streams.awaitAnyTermination()
    return 1  # a stream stopped: exit non-zero so the container restarts


def cmd_run_all(args: argparse.Namespace, settings: Settings) -> int:
    """The whole batch path once, in one Spark application: what CI and Airflow run."""
    from fleet_lakehouse.ingest import gtfs
    from fleet_lakehouse.jobs import activity, bronze, gold, quality, silver
    from fleet_lakehouse.tables import create_tables

    if args.fixture:
        _step(
            "replay the recorded HFP sample into landing",
            lambda: cmd_replay_fixture(args, settings),
        )
        feed_dir = gtfs.copy_fixture(FIXTURES / "gtfs", settings.landing_dir, FIXTURE_FEED_DATE)
    else:
        feed_dir = _step("download HSL GTFS", lambda: gtfs.download(settings.landing_dir))
    spark = _step("start Spark", lambda: _spark(settings, "run-all"))
    _step("create tables", lambda: create_tables(spark, settings))
    _step("GTFS: bronze append, silver MERGE (batch)", lambda: gtfs.load(spark, settings, feed_dir))
    _step(
        "bronze: land raw HFP (Structured Streaming, availableNow)",
        lambda: bronze.run(spark, settings),
    )
    _step(
        "silver: parse, validate, quarantine, de-duplicate, MERGE",
        lambda: silver.run(spark, settings),
    )
    _step(
        "gold: live route delay, 5-minute windows (watermark)",
        lambda: activity.run(spark, settings),
    )
    ok = _step(
        "gold: dbt v2 build over Spark Thrift (models + tests)",
        lambda: gold.run(spark, settings, "build"),
    )
    passed = _step("quality gate", lambda: quality.run(spark, settings, args.max_lag_minutes))
    return 0 if ok and passed else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="fleet-lakehouse", description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)

    il = sub.add_parser("ingest-live", help="HSL HFP MQTT -> Kafka or landing files")
    il.add_argument("--sink", choices=["kafka", "files"], help="default: from LAKEHOUSE_SOURCE")
    il.add_argument("--minutes", type=float, help="stop after this long (default: run forever)")
    il.add_argument(
        "--vp-every",
        type=float,
        default=10.0,
        help="keep one position per vehicle every N seconds (0 = all)",
    )
    il.add_argument("--modes", default="bus", help="comma-separated: bus,tram,metro,train,ferry")
    il.add_argument("--routes", help="comma-separated GTFS route ids to keep (default: all)")
    il.add_argument("--gzip", action="store_true", help="gzip landing files")
    il.set_defaults(fn=cmd_ingest_live)

    sub.add_parser("replay-fixture", help="copy the recorded HFP sample into landing").set_defaults(
        fn=cmd_replay_fixture
    )
    lg = sub.add_parser("load-gtfs", help="HSL GTFS stops and routes -> bronze, silver")
    lg.add_argument("--fixture", action="store_true", help="use the subset in tests/fixtures")
    lg.set_defaults(fn=cmd_load_gtfs)

    sub.add_parser("init", help="create schemas and Delta tables").set_defaults(fn=cmd_init)
    for step, helptext in [
        ("bronze", "land raw HFP messages into bronze"),
        ("silver", "bronze -> validated, de-duplicated silver"),
        ("activity", "silver -> live 5-minute route delay (streaming gold)"),
    ]:
        sp = sub.add_parser(step, help=helptext)
        sp.add_argument("--continuous", action="store_true", help="keep the stream running")
        sp.set_defaults(fn=_stream_step(step))

    gd = sub.add_parser("gold", help="run dbt v2 on Spark (default: dbt build)")
    gd.add_argument("dbt_command", nargs="?", default="build")
    gd.add_argument("dbt_args", nargs=argparse.REMAINDER, help="passed to dbt as-is")
    gd.set_defaults(fn=cmd_gold)
    sub.add_parser("serve-sql", help="Spark Thrift server for SQL clients and dbt").set_defaults(
        fn=cmd_serve_sql
    )

    ck = sub.add_parser("check", help="cross-layer quality gate")
    ck.add_argument("--max-lag-minutes", type=int, help="also require fresh data (live mode)")
    ck.set_defaults(fn=cmd_check)
    sub.add_parser("maintain", help="OPTIMIZE, VACUUM, time travel").set_defaults(fn=cmd_maintain)
    sub.add_parser("stream", help="run all streams continuously").set_defaults(fn=cmd_stream)
    sub.add_parser(
        "serve", help="streams + daily GTFS + Thrift SQL endpoint (compose)"
    ).set_defaults(fn=cmd_serve)

    ra = sub.add_parser("run-all", help="GTFS + bronze + silver + gold + checks, once")
    ra.add_argument(
        "--fixture",
        action="store_true",
        help="use the recorded sample instead of live data (CI, first try)",
    )
    ra.add_argument("--max-lag-minutes", type=int, help="also require fresh data (live mode)")
    ra.set_defaults(fn=cmd_run_all)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.fn(args, Settings.from_env())


if __name__ == "__main__":
    sys.exit(main())
