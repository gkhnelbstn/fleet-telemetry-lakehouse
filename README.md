# Fleet telemetry lakehouse

<p>
<picture><source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/img/hero-tall-dark.svg"><source media="(max-width: 600px)" srcset="docs/img/hero-tall-light.svg"><source media="(prefers-color-scheme: dark)" srcset="docs/img/hero-wide-dark.svg"><img src="docs/img/hero-wide-light.svg" width="100%" alt="A map of the Helsinki region drawn only from live bus positions, with the departures that left more than three minutes late marked."></picture>
</p>

Helsinki publishes the position of every bus, live. This project streams that feed into a Delta Lake lakehouse and turns it into tables that show where and when buses lose time.

## What 25 minutes of traffic showed

The sample was recorded on 9 December 2026, from 22:04. It is in the repo, and CI runs on it.

- **7,261 departures** on 146 routes: 79.3% on time, 15.5% more than 3 minutes late, 5.2% more than 1 minute early.
- **Route 30 bunches.** In one direction, a bus left far too close to the one ahead 14 times out of 20.
- **Route 560 has the worst stretch.** Santerlantie to Tapaninkyläntie takes 104 seconds, and the timetable allows 60.
- **248 of 49,849 messages were bad.** They are kept aside with the reason, not dropped.

Late evening is quiet. Record at rush hour with `ingest-live` to see the real trouble spots.

## How it works

```mermaid
flowchart LR
    MQTT["Live bus feed<br/>(MQTT)"] --> K[("Kafka")]
    K -->|"Spark Structured<br/>Streaming"| B["Bronze<br/>as received"]
    B -->|"8 quality rules"| S["Silver<br/>clean events"]
    B --> Q["Quarantine<br/>+ reason"]
    S -->|"streaming"| L["Delay,<br/>every 5 minutes"]
    S -->|"dbt v2, hourly<br/>with Airflow 3"| G["Gold<br/>segments, punctuality,<br/>dwell time, bunching"]
```

Bronze keeps every message exactly as it arrived. When a rule changes, the tables are rebuilt from it, because the feed itself keeps no history.

## Run it

The whole platform, live. It needs Docker with about 8 GB of memory:

```bash
docker compose build
docker compose up -d
```

Airflow is on <http://localhost:8080> and Spark on <http://localhost:4040>. Any SQL client can query the tables at `localhost:10000`.

To run the pipeline once on the recorded sample, see [the details](docs/details.md#2-the-pipeline-on-the-sample-linux-macos-wsl).

## Read more

- [The tables and the question each one answers](docs/details.md#the-problem-and-what-the-data-shows)
- [Why a lakehouse](docs/details.md#why-a-lakehouse-here) and [how the data is checked](docs/details.md#data-quality)
- [Notes on dbt v2 with open-source Spark](docs/details.md#dbt-v2-notes)
- [Databricks](docs/details.md#3-databricks): the bundle is written, but not deployed

Bus data: Helsinki Region Transport (HSL), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The picture above is drawn from it. Code: MIT.
