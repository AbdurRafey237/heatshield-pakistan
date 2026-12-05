# Phase 1 · Learning the platform — Databricks

## Core components (plain terms)

| Component | What it is, simply | Where HeatShield uses it |
|---|---|---|
| **Workspace** | The web app where notebooks, files, jobs, pipelines and dashboards live. | Everything below. |
| **Serverless compute** | Spark that starts on demand; no clusters to size or switch off. Free Edition offers *only* serverless. | Notebook tasks, the pipeline, the SQL warehouse. |
| **Unity Catalog** | One catalogue and permission system for all data: `catalog.schema.table`, plus **volumes** for raw files. | Catalog `heatshield` with schemas `landing`, `bronze`, `silver`, `gold`, `ops`. |
| **Delta Lake** | The table format: Parquet files plus a transaction log, giving ACID writes, time travel and schema enforcement. | Every table. |
| **Auto Loader** (`read_files`) | Incrementally discovers new files in cloud storage and loads only what is new. | Bronze streaming tables. |
| **Lakeflow Spark Declarative Pipelines** | You declare *what* each table should contain (SQL or Python); the engine works out order, retries, incremental refresh and data-quality **expectations**. | The bronze → silver → gold pipeline. |
| **Lakeflow Jobs** | Orchestrator: a graph of tasks (notebooks, pipelines, SQL…) with schedules and parameters. | `heatshield_daily_refresh`. |
| **Databricks SQL warehouse** | Serverless SQL engine for BI queries. | Serves the dashboard and Genie. |
| **AI/BI Dashboards & Genie** | Built-in dashboards, plus a chat interface that turns plain-English questions into SQL over chosen tables. | Heat-stress dashboard and the "Ask HeatShield" Genie agent. |
| **Git folders & bundles** | A Git repo cloned into the workspace; a *bundle* (`databricks.yml`) describes jobs and pipelines as code and deploys them. | The whole project is deployed from this repo. |

## What the getting-started material teaches about the interface

The official ETL quick start ("Build an ETL pipeline with Apache Spark") walks a beginner through the left
sidebar (**New**, **Compute**), creating a notebook, running cells with **Shift + Enter**, ingesting JSON
incrementally with **Auto Loader** into a Delta table, previewing it with `display()`, and turning the
notebook into a job with the **Schedule** button (**Run now**, then the **Last run** link to inspect output).
The Free Edition guide adds that the workspace is serverless-only and quota-limited, and points to the SQL
editor, Genie and Lakeflow as the main tools for exploring data and building pipelines.

## What problem does Databricks solve, and how is it different?

Organisations used to keep a **data lake** (cheap files, any format, but no transactions or quality
guarantees) *and* a **data warehouse** (fast, reliable SQL, but expensive and closed). Data was copied
between them and drifted. Databricks' answer is the **lakehouse**: keep data once, in open formats (Delta /
Parquet, Iceberg) in object storage, and add warehouse features on top — ACID transactions, governance
through Unity Catalog, fast SQL, streaming and ML on the *same* tables.

| Compared with | Main difference |
|---|---|
| Snowflake | Snowflake is a managed SQL warehouse first; Databricks is Spark-first and runs Python, streaming and ML natively on open-format tables. |
| AWS Glue + Athena + S3 | Same open-lake idea, but assembled from separate services; Databricks gives one workspace, one catalogue and declarative pipelines with built-in quality checks. |
| Kafka | Kafka moves events; it does not store analytical tables or run SQL/BI. Databricks can *consume* Kafka. |
| Microsoft Fabric | Closest in spirit (OneLake + Spark + Power BI) but tied to the Microsoft ecosystem and capacity-based licensing. |

**Why it fits HeatShield:** weather arrives as nested JSON files that need incremental loading, heavy
array-to-row transformation, window-function analytics over millions of hourly rows and a BI layer — one
platform, open formats, and a free tier that does not expire before the demo.

## Free Edition constraints we designed around

* Serverless only; one SQL warehouse (2X-Small); one active pipeline per type; max 5 concurrent job tasks.
* Outbound internet limited to trusted domains — tested on day one: `archive-api.open-meteo.com`,
  `geocoding-api.open-meteo.com`, GitHub and PyPI are reachable (see `notebooks/00_setup.py`).
* No personal access tokens needed: code arrives through a **Git folder** and is deployed from the
  workspace's **Deployments** panel, so no secret ever leaves the platform.

**Sources:** Databricks Free Edition guide and limitations page; Databricks "Build an ETL pipeline with
Apache Spark" quick start (docs.databricks.com, accessed Dec 2026).
