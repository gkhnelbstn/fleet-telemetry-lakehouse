# Fleet telemetry lakehouse: the details

The short version is in the [README](../README.md).

**Where and when do Helsinki's buses lose time?**

This project ingests live telemetry from every bus of HSL, the Helsinki region's public
transport authority, which publishes the feed openly over MQTT. The data flows through a
streaming Delta Lake lakehouse, and dbt v2 builds gold tables that show:

- which **stop-to-stop segments** add the most delay;
- how **punctual** each route is, hour by hour;
- **dwell time**: how long the doors stay open at a stop;
- **bunching**: buses on one route arriving together instead of at their scheduled interval.

**Stack:**
- Spark Structured Streaming;
- Delta Lake (liquid clustering, MERGE, time travel);
- Kafka;
- dbt v2 (the Rust engine);
- Airflow 3;
- Terraform;
- Docker;
- GitHub Actions.

The same code also runs on Databricks with Unity Catalog.

```mermaid
flowchart LR
    subgraph src[Sources]
        MQTT["HSL HFP<br/>live MQTT, every bus"]
        GTFS["HSL GTFS<br/>stops, routes (daily)"]
    end
    MQTT -->|"bridge (paho-mqtt)<br/>positions thinned to 1 / 10 s / vehicle"| K[("Kafka<br/>hfp.raw<br/>key = vehicle")]
    subgraph lh["Lakehouse: Delta Lake on S3 (SeaweedFS locally, AWS S3 or Unity Catalog in the cloud)"]
        B["bronze.hfp_raw<br/>append-only, as received"]
        S1["silver.vehicle_positions"]
        S2["silver.stop_events"]
        Q["silver.quarantine<br/>+ failed rule"]
        D["silver.stops / routes"]
        G1["gold.route_delay_5min<br/>streaming, watermark"]
        G2["gold marts (dbt v2)<br/>segments, punctuality,<br/>dwell time, bunching"]
    end
    K -->|"Structured Streaming"| B
    B -->|"parse, 8 DQ rules,<br/>dedupe, MERGE"| S1 & S2
    B --> Q
    S1 -->|"5-min windows"| G1
    GTFS -->|"MERGE upsert"| D
    S2 & D & G1 -->|"Spark Thrift"| G2
    AF["Airflow 3 (hourly)<br/>freshness → dbt build + tests"] -.-> G2
    TF["Terraform<br/>bucket + topic (local)<br/>S3 + IAM (AWS)"] -.-> K & lh
```

## The problem and what the data shows

HSL sends a message for every event of every vehicle:
- position updates (VP);
- stop events: arrival, departure, doors opened, doors closed and passing a stop without
  stopping (ARR, DEP, DOO, DOC, PAS, …).

Every stop event carries the scheduled time (`ttarr`/`ttdep`). The pipeline therefore
measures how much later than scheduled a bus actually left a stop. It does not depend on
the rounded delay figure that the bus itself reports.

| Mart | Question |
|---|---|
| `fct_stop_departures` | How late did each bus leave each stop? (incremental MERGE) |
| `fct_segment_runs` → `mart_segment_hotspots` | Which stop-to-stop segments **add** delay, and how many minutes in total? |
| `mart_route_punctuality` | Share of on-time departures (−1 to +3 min) by route and local hour |
| `fct_headways` → `mart_bunching` | How often does a bus leave less than 25% of the scheduled interval after the previous bus on the route? |
| `int_stop_visits` | Dwell time: seconds the doors were open at each stop visit |
| `mart_route_delay_hourly` | Hourly roll-up of the **streaming** 5-minute delay table |

### Results on the recorded sample

The sample covers 25 minutes of real traffic: 2026-12-09, 22:04–22:29 Helsinki time. It is
committed in `tests/fixtures`, and CI runs on the same data.

- **7,261 departures** were measured, from 552 journeys on 146 routes.
  - **79.3%** were on time.
  - **15.5%** left more than 3 minutes late.
  - **5.2%** left more than 1 minute early.
  - The median departure was 56 s late, and the 90th percentile was ~4 min late.
- **Route 30, direction 1, showed bunching on 14 of its 20 headways (70%).**
  - On average, a bus followed the previous one after 30% of the scheduled interval.
  - Across both directions, route 30's departures averaged 8.7 min late.
  - Late buses catching up with the bus ahead of them is the classic bunching pattern.
- **The worst segments are on route 560**, a cross-town line.
  - Santerlantie → Tapaninkyläntie takes 104 s against 60 s scheduled, so every run
    loses about 45 s.
- **Data quality:**
  - 49,849 raw messages → 49,601 silver rows + 248 quarantined (0.5%).
  - 100% of the stop ids match GTFS.
  - A dbt test caught one segment with a negative run time. GPS stop detection had
    recorded the bus leaving a stop before it left the previous one. Such detection errors
    are now filtered out.

Late evening is a quiet period. To see the real hotspots, record during rush hour (07–09
or 15–18 Helsinki time) with `ingest-live`.

## Why a lakehouse here

1. **Continuous, high-volume input.**
   - Every bus in the region sends several messages a minute.
   - A warehouse would charge to load every raw message.
   - Plain files on S3 cannot safely absorb messages that arrive late, twice or again
     after a resend.
   - Delta adds ACID commits on cheap object storage. Streaming appends and batch MERGEs
     write to the same tables without corrupting each other.
2. **Replay and correction.**
   - Bronze keeps every message exactly as it arrived, and it is append-only.
   - When a silver rule changes, the pipeline replays from bronze. It never needs to fetch
     again from HSL, which keeps no history.
   - Time travel shows what a table looked like before a bad job ran
     (`fleet-lakehouse maintain`).
3. **Streaming and batch on the same tables.**
   - The 5-minute delay table is a stream with a watermark.
   - The segment and bunching analysis needs whole journeys, so it runs as dbt batch
     models.
   - Both read the same silver Delta tables. There is no second copy in a warehouse and
     no second definition of "delay".

**Delta features used:**
- liquid clustering (`CLUSTER BY`) instead of fixed partitions;
- an insert-only MERGE on `event_id`, so a retried silver micro-batch writes nothing twice;
- `delta.appendOnly` on bronze;
- schema enforcement;
- daily `OPTIMIZE` and `VACUUM`;
- time travel.

## How it runs

The same code runs in three places; only environment variables change (`config.py`).

| | Source | Storage | Catalog | Gold |
|---|---|---|---|---|
| **local / CI** | recorded HFP files | Delta on local disk | embedded Hive metastore | dbt v2 → in-process Spark Thrift |
| **docker compose** | live MQTT → Kafka | Delta on S3 (SeaweedFS) | Hive metastore (volume) | Airflow → dbt v2 → Spark Thrift |
| **Databricks** | MQTT → UC volume | managed tables | Unity Catalog | `dbt build --target databricks` |

### 1. The whole platform, live (docker compose)

Needs Docker with about 8 GB of RAM.

```bash
docker compose build
docker compose up -d
```

| Service | What it does | UI |
|---|---|---|
| `terraform` | creates the S3 bucket and the `hfp.raw` topic, then exits | |
| `ingest` | bridges HSL MQTT to Kafka | |
| `spark` | bronze, silver and live-gold streams; daily GTFS reload and OPTIMIZE/VACUUM; SQL over Thrift | Spark UI: <http://localhost:4040> |
| `airflow` | runs the `hsl_gold` DAG hourly: `dbt source freshness`, then `dbt build` | <http://localhost:8080> |
| `seaweedfs` | S3-compatible object store for the Delta tables | <http://localhost:8888> |
| `kafka` | single-broker Kafka in KRaft mode | `localhost:29092` |

Any SQL client (DBeaver etc.) can query the tables through the Hive JDBC endpoint at
`localhost:10000`, with no authentication.

### 2. The pipeline on the sample (Linux, macOS, WSL)

```bash
uv sync
uv tool install "dbt==2.0.17"              # dbt v2, the Rust engine
export DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true
uv run fleet-lakehouse run-all --fixture   # replay → bronze → silver → gold → dbt → checks
```

On Windows, use the Docker image (`docker run … fleet-lakehouse:dev run-all --fixture`) or
WSL. Spark does not run natively on Windows without Hadoop's `winutils`.

You can also run each step on its own:
- `fleet-lakehouse ingest-live --minutes 30` records live data into `data/landing`;
- `bronze`, `silver` and `activity` accept `--continuous`;
- `gold`, `check`, `maintain` and `serve-sql` take no extra options.

### 3. Databricks

`databricks/databricks.yml` is an Asset Bundle. It runs the same wheel as a job:
bronze → silver → live delay → dbt → quality. On Databricks, `LAKEHOUSE_CATALOG=fleet`
makes every table a Unity Catalog managed table. The bundle is written but **not
deployed**: deploying it needs a Databricks workspace, and CI does not have one.

## Data quality

- **Silver rules** give every rejected message a named reason and keep it in
  `silver.quarantine` instead of dropping it. The rules:
  - `unparseable_payload`;
  - `unknown_event_type`;
  - `missing_vehicle`;
  - `invalid_tst`;
  - `missing_journey`;
  - `missing_position` (outside the Helsinki bounding box);
  - `invalid_speed`;
  - `missing_stop`.
- **dbt tests (26):**
  - uniqueness and not-null;
  - relationships to `dim_stop`;
  - value ranges;
  - door events fall inside their stop visit;
  - segment delays add up;
  - cross-layer: quarantine rate < 5%, and at least 95% of stop ids resolve to GTFS;
  - `dbt source freshness` in live mode.
- **Quality gate** (`fleet-lakehouse check`). CI fails if any of these happens:
  - silver has duplicate ids;
  - some bronze messages appear in neither silver nor quarantine;
  - quarantine is above 5%;
  - the data is stale (live mode only).

## dbt v2 notes

The gold layer uses **dbt v2**, the Fusion engine rewritten in Rust (`uv tool install dbt`).
It parses and type-checks every model before it runs anything. Using it with open-source
Spark took the following:

- **Thrift connection.** The `spark` adapter is still beta: it needs
  `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true` and connects over Thrift only. The project starts
  a Thrift server inside its own Spark session (`HiveThriftServer2.startWithContext`). dbt
  therefore sees exactly the tables the streams wrote, and no separate metastore service
  is needed.
- **Thrift session setup.** Two settings matter, and both must be in place when the
  session is built. Setting them later is too late:
  - the Delta jars must be on the driver class path, not only in `spark.jars.packages`;
  - `hive.server2.authentication=NOSASL` must be set.
- **Source config.** `loaded_at_field` moves under `config:` in source definitions.
- **STRUCT results.** The adapter cannot read `STRUCT` results, so `OPTIMIZE` runs from
  Python rather than from a dbt macro.
- **Databricks.** v2 fully supports the `databricks` target. The models are the same for
  both targets.

## Repository layout

```
src/fleet_lakehouse/   ingest (MQTT bridge, GTFS); jobs (bronze, silver, activity, gold,
                       quality, maintenance); tables (DDL); spark, config, cli
dbt/                   staging → intermediate → marts, tests, profiles (local/docker/databricks)
airflow/dags/          hsl_gold: hourly dbt v2 freshness + build
terraform/local/       bucket + Kafka topic for compose
terraform/aws/         S3 (versioned, KMS, lifecycle, no public access) + IAM role
databricks/            Asset Bundle
tests/                 unit tests, the recorded HFP sample and a GTFS subset
.github/workflows/     lint; unit + end-to-end; terraform validate; image build
```

## Data licence

The vehicle telemetry (HFP) and GTFS data come from Helsinki Region Transport (HSL) and
are licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Source:
<https://digitransit.fi/en/developers/apis/5-realtime-api/vehicle-positions/>. The sample
in `tests/fixtures` is an unmodified recording of that feed. The code is under the MIT
licence.
