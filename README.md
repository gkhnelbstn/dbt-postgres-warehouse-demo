# NYC taxi warehouse with dbt

<p>
<picture><source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/img/hero-tall-dark.svg"><source media="(max-width: 600px)" srcset="docs/img/hero-tall-light.svg"><source media="(prefers-color-scheme: dark)" srcset="docs/img/hero-wide-dark.svg"><img src="docs/img/hero-wide-light.svg" width="100%" alt="Two floors of a warehouse. The lower one holds 94.6 million raw taxi trips, 2.5 percent of them flagged as invalid. The upper one holds the valid trips in order."></picture>
</p>

Two years of New York taxi trips in PostgreSQL, modelled with dbt into a star schema. The load is incremental: run it twice and the second run loads nothing.

## What it does

- **94,588,040 trips** from 48 monthly files. The row count of every file is checked against the source.
- **35 minutes** to download and load 47 of those files on a laptop.
- **22 dbt models**, with a test on every primary and foreign key. All 105 build steps passed.
- **2,319,504 trips (2.5%) break a validity rule.** They are flagged, not deleted, and stay out of the reports.

## How it works

```mermaid
flowchart LR
    F["Monthly files"] -->|"only new or<br/>changed ones"| R["Raw tables"]
    R --> S["Staging<br/>one shape,<br/>validity flag"]
    S --> T["Trips<br/>+ 7 dimensions"]
    T --> A["7 aggregates<br/>daily, hourly, lanes,<br/>airports, payments"]
    T --> Q["File check<br/>every row accounted for"]
```

- **Only what changed.** Each file's published version is compared with the last load. A month that the city republishes is loaded again; the rest is skipped.
- **One file, one transaction.** A failed load rolls back, and an interrupted download picks up where it stopped.
- **The same rule in dbt.** The fact table and the aggregates replace only the months that are new.

## Run it

You need Docker and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env        # then set PGPASSWORD
docker compose up -d --wait
uv sync
set -a; source .env; set +a

# a small sample: two months, the first 50,000 rows of each file
uv run tlc-ingest --dataset yellow --dataset green --from 2026-08 --to 2026-09 --max-rows 50000
uv run dbt deps
uv run dbt build
```

## Read more

- [Browse the models](https://gkhnelbstn.github.io/dbt-postgres-warehouse-demo/) on the dbt docs site
- [How the ingestion works](docs/details.md#ingestion-tlc-ingest) and [how the models are built](docs/details.md#dbt), with the [full lineage graph](docs/lineage.png)
- [The full 24-month load, measured](docs/details.md#measured-full-load)
- [airflow3-elt-pipeline](https://github.com/gkhnelbstn/airflow3-elt-pipeline) runs this warehouse on a schedule

Data: trip records published by the [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Code: MIT.
