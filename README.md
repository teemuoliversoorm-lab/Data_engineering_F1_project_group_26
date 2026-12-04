# F1 Analytics Data Platform

**Data Engineering Project 2 — Group 26**
University of Tartu, III Semester

An analytical pipeline that ingests Formula 1 qualifying/race data from the
[OpenF1 API](https://openf1.org/docs/), loads it through a bronze → silver →
gold medallion architecture in PostgreSQL (orchestrated by Airflow, transformed
by dbt), and answers six business questions about qualifying vs. race
performance for the 2025–2026 seasons.

**Team:** Ahto Kiil, Dagmar Läänemets, Georg Allikas, Kerttu Tilk, Teemu-Oliver Soorm

For the original Project 1 proposal (FastF1-based, before the source switch to
OpenF1), see [`Reports/Project_1_long_version.md`](Reports/Project_1_long_version.md).
For the Project 2 assignment brief, see [`Reports/Project_2.md`](Reports/Project_2.md).

---

## Business questions

1. How frequently does the pole position (P1) qualifier win the race?
2. Which teams gained or lost the most net positions across the season?
3. Which individual drivers gained or lost the most positions across the season?
4. How many times, and at which circuits, did the driver starting P1 retain the lead at the end of lap 1?
5. What is the head-to-head qualifying position gap between teammates, and does it translate into final race results?
6. What is the largest qualifying time gap (and position) to pole from which a driver still managed to win the race?

---

## Repository layout

The numbered folders follow the pipeline order.

```
.
├── 00_dags/            Airflow DAGs
│   ├── f1_ingestion.py
│   └── f1_duckdb_refresh.py
├── 01_ingestion/        Python: OpenF1 client, data-quality checks, bronze loader
│   ├── openf1.py         API client + field mapping
│   ├── quality.py        the data-quality check + parameter validation
│   ├── extract.py        pulls and adapts one session (laps + results)
│   ├── load_bronze.py    idempotent load into bronze
│   ├── cli.py             manual ingestion and source archive backfill
│   └── sql/bronze_setup.sql
├── 02_dbt/              dbt project: bronze -> silver -> gold
│   └── models/{silver,gold}/
├── 03_queries/          the 6 business-question SQL queries (run against gold)
├── 04_duckdb/           optional DuckDB refresh, comparison, and tests
├── archive/             Project 1 legacy, not used by the running pipeline
├── docs/
│   ├── data_flow.md     how data moves OpenF1 -> bronze -> silver -> gold (diagrams, lineage, key fields)
│   └── data_model.md    OpenF1 field mapping, source archive, and limitations
├── tests/test_pipeline.py
├── docker/              Dockerfiles for PostgreSQL, Airflow, dbt, and DuckDB
└── compose.yaml
```

---

## Architecture

```
  OpenF1 API
      |  laps, session_result (+ drivers, grid, position)
      v
  00_dags/  Airflow: extract -> check -> load, one session at a time
      |
      v
  bronze    PostgreSQL, original endpoint JSONB per session + adapted lap/result rows
      |
      v  build_warehouse (same DAG, runs after all sessions are attempted)
  02_dbt/   silver (typed views) -> gold (star schema: 2 facts, 4 dims)
      |
      v
  03_queries/  the 6 business-question SQL queries
```

1. **Source.** OpenF1 provides lap timing at driver–lap–session grain and
   classifications at driver–session grain.
2. **Ingestion.** `f1_ingestion` extracts, validates, and loads one
   `(season, round, session)` batch per mapped task group. The extraction task
   logs the OpenF1 meeting ID, session ID, and row counts. Airflow passes the
   payload through XCom to validation and loading.
3. **Storage.** PostgreSQL stores the original endpoint records in
   `bronze.openf1_sessions` and the adapted lap and result rows in separate
   Bronze tables. Transactional session replacement supports reruns. PostgreSQL
   fits the project's indexed fact-to-dimension joins and runs locally in Compose.
   The warehouse holds about 66,500 laps across 92 sessions, roughly 75 MB in
   total (2 December 2026); see [Data volume](docs/data_flow.md#data-volume).
4. **Transformation.** `build_warehouse` runs `dbt build` after the session tasks
   finish. dbt builds two Silver views and six Gold tables, and runs 27 data
   tests. A successful build queues the separate DuckDB DAG. `report_status` then
   determines the ingestion run's final status. [dbt automation](#dbt-automation)
5. **Serving.** Six SQL queries run against PostgreSQL Gold. The optional DuckDB
   DAG copies five Gold tables and compares Q2 and Q4 between engines.
   [Business queries](03_queries/) · [DuckDB bonus](#duckdb-bonus)

For a more detailed overview, including the DAG task flow, table-by-table
lineage from bronze to gold, and how key fields change at each stage, see
[docs/data_flow.md](docs/data_flow.md).

---

## Data sources

| Dataset | OpenF1 endpoint | Grain |
|---|---|---|
| Lap timing | `laps`, plus `position` for approximate lap-end position | One row per driver, per lap, per session |
| Session results | `session_result`, `starting_grid`, `drivers` | One row per driver, per session |

See [`docs/data_model.md`](docs/data_model.md) for the full field mapping and
known OpenF1 limitations (approximate lap positions, name-derived driver/team IDs).

---

## Data model

The warehouse covers Grand Prix qualifying and the main race. Sprint
qualifying, sprint results, and sprint points are outside the project scope.

| Model | Grain or history |
|---|---|
| `FactLap` | One row per driver, lap, session, and event |
| `FactDriverEventResult` | One row per driver per Grand Prix main race. Grand Prix qualifying is joined when available. Grid, finish, and points describe the main race. |
| `DimDriver`, `DimEvent` | Type 1. One row per driver identity or championship event. |
| `DimTeam` | Type 1 within each OpenF1 team label. Kick Sauber and Audi have separate `TeamKey` values. |
| `DimDriverTeamAssignment` | Type 2 history of observed driver–team affiliations, with effective and expiration dates. |

Both facts use `EventKey`, `DriverKey`, and `TeamKey` to join to their
dimensions. `DimDriverTeamAssignment` uses `DriverKey` and `TeamKey` to
record affiliation history. The implemented model uses text keys derived from
OpenF1 data. [Current dbt model definitions](02_dbt/models/gold/schema.yml)

### dbt model dependencies

```mermaid
flowchart LR
    BR["bronze.session_results"] --> SR["silver.session_results"]
    BL["bronze.laps"] --> SL["silver.laps"]
    SR --> SL
    SR --> DD["DimDriver"]
    SR --> DT["DimTeam"]
    SR --> DE["DimEvent"]
    SR --> DA["DimDriverTeamAssignment"]
    SR --> FR["FactDriverEventResult"]
    SL --> FL["FactLap"]
    DD --> FR
    DD --> FL
    DT --> FR
    DT --> FL
    DE --> FR
    DE --> FL
```

---

## Setup

Requires Docker Desktop (Linux containers) or Docker Engine with Compose v2.

```sh
cp .env.example .env        # edit passwords before first startup
docker compose --profile tools build
docker compose up -d
docker compose ps           # wait for warehouse / airflow-webserver / airflow-scheduler healthy
```

Airflow UI: http://localhost:8080 (credentials from `.env`).
PostgreSQL: `localhost:5433` (credentials from `.env`); bronze/silver/gold are
separate schemas in the same `f1_warehouse` database. On first setup,
`f1_ingestion` starts paused. The trigger-only `f1_duckdb_refresh` DAG
starts enabled so it can process the first refresh. On an existing installation,
Airflow preserves the saved pause setting. If a DuckDB run is queued and its
DAG is paused, unpause it once. The queued run will proceed automatically.

```sh
docker compose exec airflow-scheduler airflow dags unpause f1_duckdb_refresh
```

### Upgrading an existing installation after DAG changes

1. Let any active ingestion run finish. Before rebuilding the images, pause
   ingestion so a due weekly run cannot start against the previously saved graph.
   On a running stack, use `docker compose exec airflow-scheduler airflow dags pause f1_ingestion`.
   If the stack is already stopped, start only the metadata database and use
   a one-off CLI container:

   ```sh
   docker compose up -d --wait airflow-db
   docker compose run --rm --no-deps airflow-scheduler airflow dags pause f1_ingestion
   ```

2. Run `docker compose --profile tools build` and `docker compose up -d`.
   In the Airflow UI, check the ingestion DAG's current Graph view for
   `build_warehouse → trigger_duckdb_refresh → report_status`. Check that the
   bonus DAG is enabled and shows `refresh_duckdb → compare_engines`.
3. Unpause `f1_ingestion`. A due weekly run can now start. To verify the
   upgrade, check that its task history includes `report_status` and that the
   triggered bonus run completes `compare_engines`.

---

## Run the pipeline

**Fully automatic (default):** unpause `f1_ingestion` in the Airflow UI and
trigger it with no configuration (or wait for the weekly schedule). It
discovers every completed round for `seasons: [2025, 2026]` from OpenF1's own
calendar and skips anything already loaded in bronze, so each run — whether
weekly or manually triggered — only fetches genuinely new rounds:

```sh
docker compose run --rm pipeline -m unittest -v  # optional: verify first
# then trigger f1_ingestion from the Airflow UI with an empty / default run configuration
```

Runs automatically **every Monday 07:00 Europe/Tallinn** (`schedule` in
`00_dags/f1_ingestion.py`). You can override the defaults with a run
configuration if needed, e.g. to backfill only one season:

```json
{"seasons": [2025], "sessions": ["Q", "R"], "cutoff": "2026-11-06"}
```

**One specific session, via the CLI** (useful for debugging, or to force a
refresh of a session already in bronze — the DAG's weekly run won't
re-fetch something it's already loaded, but the CLI always will):

```sh
docker compose run --rm pipeline -m ingestion.cli ingest \
  --season 2025 --round 1 --session R --cutoff 2026-01-01
```

Each `(round, session)` pair is extracted, data-quality checked, and loaded
independently — one failing session doesn't block the others. Re-running the
same configuration is safe (see [Idempotency](#idempotency)).

After every session is attempted, the same DAG run automatically builds the
warehouse (`build_warehouse` task runs `dbt build`) — see
[dbt automation](#dbt-automation) below. You don't need to run dbt separately
unless you want to rebuild gold on demand without waiting for/triggering the
DAG:

```sh
docker compose run --rm dbt build
```

---

## dbt automation

The `build_warehouse` task in `f1_ingestion` runs `dbt build` automatically
to transform Bronze into Silver and Gold.

It works by having Airflow launch the existing `dbt` image as a **sibling
container** (`DockerOperator`), exactly as if you'd typed
`docker compose run --rm dbt build` yourself, just triggered by the DAG
instead of your terminal. It uses `trigger_rule="all_done"`, so it runs (and
rebuilds gold from whatever did land in bronze) even if some sessions failed
— a transient OpenF1 outage on one session shouldn't block the rest of the
data from reaching gold.

This requires the Airflow containers to reach the host's Docker daemon
("Docker-outside-of-Docker"): `compose.yaml` mounts `/var/run/docker.sock`
into them, and `DBT_IMAGE`/`COMPOSE_NETWORK` env vars tell the task which
image to launch and which compose network to join (so it can resolve the
`warehouse` hostname). Granting socket access gives any task full control
over the host's Docker — a real consideration on a shared/production host,
but a non-issue for this local, single-user project.

If you ever need to bypass this (e.g. a host where mounting the Docker socket
isn't possible), `docker compose run --rm dbt build` still works exactly as
before — the automation is additive, not a replacement for manual runs.

---

## How the DAG behaves when things fail

`f1_ingestion` has this task order:

```mermaid
flowchart TD
    subgraph Ingestion["f1_ingestion"]
        Plan["plan_sessions"] --> Extract["ingest_session.extract"]
        Extract --> Check["ingest_session.check"]
        Check --> Load["ingest_session.load"]
        Extract -. "XCom payload" .-> Load
        Load --> Build["build_warehouse"]
        Build --> Trigger["trigger_duckdb_refresh"]
        Trigger --> Status["report_status"]
    end
    subgraph Bonus["f1_duckdb_refresh"]
        Refresh["refresh_duckdb"] --> Compare["compare_engines"]
    end
    Trigger -. "queues bonus run" .-> Refresh
```

### The design choice

`build_warehouse` uses `all_done` so it builds Gold after ingestion finishes,
including when some sessions fail. `trigger_duckdb_refresh` requires a
successful `build_warehouse` task before it queues the bonus DAG.

- **One bad session must not block the rest.** Sessions load independently and
  each load is atomic (all of a session's rows or none), so bronze never holds
  half a session. If OpenF1 hiccups on one session, the other sessions still
  reach silver/gold instead of waiting for a human to fix one problem.
- **`dbt build` is safe to run on partial data.** It rebuilds silver/gold from
  whatever is in bronze, and its 27 tests fail the task if the result is
  inconsistent (duplicates, orphaned keys, bad lap times).
- **It is idempotent.** Re-running it on unchanged bronze gives identical gold.

The catch: Airflow decides a run's final state from its *last* tasks only.
If `trigger_duckdb_refresh` were last, it would succeed and the run would show
green even when ingestion failed (we reproduced exactly this). So the final
task, `report_status`, also uses `all_done`, looks at every task in the run,
and **fails the run if any task failed or was blocked by a failure**. Result:
partial data still gets refreshed, but a failure is never hidden.

### What happens in each scenario

| Scenario | ingest_session | build_warehouse | trigger_duckdb_refresh | report_status | Run state |
|---|---|---|---|---|---|
| Normal week, new race loaded | success | runs | runs | success | success |
| Nothing new (no race, or all already loaded) | skipped (nothing to map) | runs (rebuilds same data) | runs | success | success |
| One session fails (e.g. OpenF1 error), others fine | that session failed, rest success | runs on the data that loaded | runs | **fails**, names the failed task | **failed** |
| OpenF1 live-session lock (HTTP 401) on every call | all failed, or `plan_sessions` failed | runs on existing data | runs | **fails** | **failed** |
| `plan_sessions` fails (e.g. calendar unreachable, bad config) | upstream_failed (never ran) | runs, rebuilds unchanged data | runs | **fails** | **failed** |
| `build_warehouse` fails (dbt test or model error) | success | failed | blocked (`upstream_failed`) | **fails** | **failed** |
| `f1_duckdb_refresh` fails later, or its `compare_engines` finds DuckDB and PostgreSQL disagree (exits non-zero) | unaffected | unaffected | already succeeded (it only sends the trigger) | success | **success** (the failure shows only in the `f1_duckdb_refresh` DAG) |

Failed tasks retry first (the DAG's default retries), so the table shows the
state after retries are used up.

### The known trade-off

When `plan_sessions` fails, nothing new was loaded, so `build_warehouse` and
`trigger_duckdb_refresh` just redo work on unchanged data (about 15 seconds).
That is wasted but harmless, and the run still turns red via `report_status`.
We accepted this on purpose to keep the DAG simple: skipping them only in this
case needs an extra gate task and one more concept to follow.

If the data grows large enough that an empty rebuild becomes slow or costly,
revisit this: make `build_warehouse` depend on `plan_sessions` succeeding (the
mapped sessions can stay `all_done`), so a planning failure skips dbt and
DuckDB instead of repeating them.

---

## DuckDB bonus

Optional (Project_2.md 2.5A, columnar engine) — never required for the
required pipeline to build or run. Full writeup, query results, and manual
run commands: [`04_duckdb/README.md`](04_duckdb/README.md).

After `build_warehouse` succeeds, `f1_ingestion` queues
`f1_duckdb_refresh` with `wait_for_completion=False`. Check the status of the
bonus run separately in Airflow.

The bonus DAG reads five Gold tables in one consistent PostgreSQL snapshot
and commits their DuckDB replacements together in `<compose-project>_duckdb-data`.
The first successful refresh after an upgrade populates the new project volume.
The comparison writes Markdown results and fails the bonus run if Q2 or Q4
differs between engines.

**Why the bonus is a demonstration at this size.** The whole warehouse is
about 75 MB (roughly 66,500 laps across 92 sessions, measured on 2 December
2026; see [Data volume](docs/data_flow.md#data-volume)). DuckDB's advantages
for large analytical scans are limited at this size, so PostgreSQL remains the
source of truth and DuckDB is an optional copy.

---

## Idempotency

Two separate layers, in order:

1. **The DAG skips what's already loaded.** `plan_sessions` in
   `00_dags/f1_ingestion.py` checks bronze first and only builds extract/check/load
   tasks for `(season, round, session_type)` combinations that aren't there yet
   (see [Run the pipeline](#run-the-pipeline)). So triggering the DAG normally
   is a no-op for rounds you already have — nothing is re-extracted or re-loaded.
2. **When a batch *is* loaded, it's a safe replace.** `01_ingestion/load_bronze.py`
   loads one session batch by deleting any existing rows for that
   `(season, round, session_type)` and inserting the freshly extracted rows, in
   a single transaction. It also replaces that session's original OpenF1
   records in `bronze.openf1_sessions`. Running the same input again produces
   the same final row counts. This was verified with a real
   session loaded twice (928 laps / 20 results both times) and is covered by
   `tests/test_pipeline.py::IdempotencyTests`.

To force a genuine refresh of a round already in bronze (e.g. after an OpenF1
correction), use the CLI directly — it skips layer 1 entirely and always
re-extracts and re-loads: `ingestion.cli ingest --season ... --round ...
--session ... --cutoff ...`.

The normal setup creates `bronze.openf1_sessions` on new and existing
warehouses. Backfill original records for previously loaded sessions with
`backfill-source-records`. The command skips archived batches and compares
source dates with the stored dates before replacing a batch. It can pick up
OpenF1 corrections. After the backfill, run `f1_ingestion` to rebuild Gold
and refresh DuckDB.

```sh
docker compose run --rm pipeline -m ingestion.cli backfill-source-records
```

[Bronze source traceability](docs/data_model.md#bronze-source-traceability)

---

## Verify

```sh
# Fast tests (data-quality checks + field mapping, no database needed)
docker compose run --rm pipeline -m unittest tests.test_pipeline -v

# Full suite, including the idempotency test against a real temporary database
docker compose run --rm -e F1_TEST_POSTGRES=1 pipeline -m unittest tests.test_pipeline -v

# dbt tests (27 tests: uniqueness, not-null, relationships, fact grains, lap-time validity)
docker compose run --rm dbt build

# After building Gold, verify DuckDB matches and fails on a deliberate mismatch
docker compose run --rm -T -v /data duckdb python - < 04_duckdb/tests/test_snapshot.py
```

---

## Query results

After dbt builds Gold, open any file in [`03_queries/`](03_queries/) in a SQL client connected to the PostgreSQL warehouse. All six queries use the `gold` schema explicitly and work with the default PostgreSQL search path. For example, run Q5 from the repository root in WSL.

```sh
docker compose exec -T warehouse sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < 03_queries/query_05_teammate_comparison.sql
```

The examples below come from the **1 December 2026** Gold build, with an
exclusive cutoff of **30 November 2026 UTC**. It covers **24 rounds in
2025** and **22 rounds in 2026** through Qatar. PostgreSQL Gold contained
**46 events**, **963 driver-event results**, and **66,517 laps**.
The Bronze archive covered **92 sessions**. The DuckDB comparison agreed
with PostgreSQL on all **21 Q2 rows** and **34 Q4 rows**.

### Q1 — how often does the P1 qualifier win?

| Races with a P1 qualifier | Wins by the P1 qualifier | Win % |
| ---: | ---: | ---: |
| 46 | 30 | 65.22 |

### Q2 — net position change by team and season

Q2 and Q3 sum grid position minus finish position when both positions are
positive. In this snapshot, **424 of 479** driver-event results contributed in
2025 and **397 of 484** contributed in 2026.

| 2025 team | Net positions | 2026 team | Net positions |
| --- | ---: | --- | ---: |
| Haas F1 Team | 134 | Racing Bulls | 72 |
| Kick Sauber | 83 | Red Bull Racing | 72 |
| Williams | 75 | Cadillac | 70 |
| Ferrari | 62 | Aston Martin | 60 |
| Aston Martin | 50 | Williams | 45 |
| Red Bull Racing | 42 | Audi | 44 |
| Alpine | 5 | Haas F1 Team | 42 |
| Mercedes | 4 | Alpine | 31 |
| McLaren | -16 | McLaren | 24 |
| Racing Bulls | -60 | Ferrari | 18 |
|  |  | Mercedes | -8 |

### Q3 — net position change by driver and season

Within each season, drivers are ranked by net positions gained. A driver
without a measured change has a `NULL` total and appears last. Driver ID breaks ties.

| 2025 driver | Net positions | 2026 driver | Net positions |
| --- | ---: | --- | ---: |
| Nico Hulkenberg | 75 | Sergio Perez | 53 |
| Oliver Bearman | 73 | Max Verstappen | 42 |
| Alexander Albon | 66 | Liam Lawson | 41 |
| Esteban Ocon | 61 | Arvid Lindblad | 35 |
| Lance Stroll | 53 | Fernando Alonso | 35 |
| Lewis Hamilton | 53 | Carlos Sainz | 33 |
| Yuki Tsunoda | 14 | Franco Colapinto | 29 |
| Franco Colapinto | 11 | Gabriel Bortoleto | 28 |
| Carlos Sainz | 9 | Esteban Ocon | 27 |
| Charles Leclerc | 9 | Lance Stroll | 25 |
| Gabriel Bortoleto | 8 | Lewis Hamilton | 20 |
| Kimi Antonelli | 8 | Isack Hadjar | 19 |
| Jack Doohan | 6 | Valtteri Bottas | 17 |
| Max Verstappen | 6 | Nico Hulkenberg | 16 |
| Liam Lawson | -1 | Oliver Bearman | 15 |
| Fernando Alonso | -3 | Kimi Antonelli | 13 |
| Oscar Piastri | -3 | Lando Norris | 13 |
| George Russell | -4 | Alexander Albon | 12 |
| Pierre Gasly | -12 | Oscar Piastri | 11 |
| Lando Norris | -13 | Ryo Hirakawa | 8 |
| Isack Hadjar | -37 | Yuki Tsunoda | 7 |
|  |  | Pierre Gasly | 2 |
|  |  | Charles Leclerc | -2 |
|  |  | Rafael Camara | -8 |
|  |  | George Russell | -21 |

### Q4 — P1 starter retained the lead at the end of lap 1

Q4 uses `GridPosition = 1`. Lap-end positions are estimated from OpenF1
position samples. The P1 starter retained the lead in **34 races**.
One P1 starter had an unknown lap-one position and is absent from the
result. Each circuit count spans both seasons.

| Season | Event | Circuit | P1 starter | Circuit count |
| ---: | --- | --- | --- | ---: |
| 2025 | Abu Dhabi Grand Prix | Yas Marina Circuit | Max Verstappen | 1 |
| 2025 | Australian Grand Prix | Melbourne | Lando Norris | 1 |
| 2025 | Austrian Grand Prix | Spielberg | Lando Norris | 2 |
| 2025 | Azerbaijan Grand Prix | Baku | Max Verstappen | 2 |
| 2025 | Bahrain Grand Prix | Sakhir | Oscar Piastri | 1 |
| 2025 | Belgian Grand Prix | Spa-Francorchamps | Lando Norris | 2 |
| 2025 | British Grand Prix | Silverstone | Max Verstappen | 1 |
| 2025 | Canadian Grand Prix | Montreal | George Russell | 1 |
| 2025 | Chinese Grand Prix | Shanghai | Oscar Piastri | 1 |
| 2025 | Dutch Grand Prix | Zandvoort | Oscar Piastri | 2 |
| 2025 | Hungarian Grand Prix | Hungaroring | Charles Leclerc | 1 |
| 2025 | Italian Grand Prix | Monza | Max Verstappen | 2 |
| 2025 | Japanese Grand Prix | Suzuka | Max Verstappen | 1 |
| 2025 | Mexico City Grand Prix | Mexico City | Lando Norris | 1 |
| 2025 | Monaco Grand Prix | Monte Carlo | Lando Norris | 2 |
| 2025 | Qatar Grand Prix | Lusail | Oscar Piastri | 2 |
| 2025 | São Paulo Grand Prix | Interlagos | Lando Norris | 1 |
| 2025 | Saudi Arabian Grand Prix | Jeddah | Max Verstappen | 1 |
| 2025 | Singapore Grand Prix | Singapore | George Russell | 2 |
| 2025 | Spanish Grand Prix | Catalunya | Oscar Piastri | 2 |
| 2025 | United States Grand Prix | Austin | Max Verstappen | 2 |
| 2026 | Austrian Grand Prix | Spielberg | George Russell | 2 |
| 2026 | Azerbaijan Grand Prix | Baku | George Russell | 2 |
| 2026 | Bahrain Grand Prix | Kuala Lumpur | Max Verstappen | 1 |
| 2026 | Barcelona Grand Prix | Catalunya | George Russell | 2 |
| 2026 | Belgian Grand Prix | Spa-Francorchamps | Kimi Antonelli | 2 |
| 2026 | Dutch Grand Prix | Zandvoort | Lando Norris | 2 |
| 2026 | Italian Grand Prix | Monza | Pierre Gasly | 2 |
| 2026 | Las Vegas Grand Prix | Las Vegas | Max Verstappen | 1 |
| 2026 | Monaco Grand Prix | Monte Carlo | Kimi Antonelli | 2 |
| 2026 | Qatar Grand Prix | Lusail | George Russell | 2 |
| 2026 | Singapore Grand Prix | Singapore | Max Verstappen | 2 |
| 2026 | Spanish Grand Prix | Madring | Lando Norris | 1 |
| 2026 | United States Grand Prix | Austin | Kimi Antonelli | 2 |

OpenF1 meeting `1308` supplies the 2026 Bahrain Grand Prix label and
Kuala Lumpur circuit label. The Bronze archive preserves the upstream record
for inspection. [Source traceability](docs/data_model.md#bronze-source-traceability)

### Q5 — does the better qualifier finish ahead of their teammate?

Each row compares a teammate pair at one event and shows both position
gaps. Both drivers need positive qualifying and finishing positions. A tie
in either session gives a `NULL` outcome and is excluded from the team-season
percentage. The query returned **347 pairs**. Two 2025 McLaren examples follow.

| Event | Norris qualifying / finish | Piastri qualifying / finish | Qualifying gap | Finish gap | Better qualifier finished ahead? |
| --- | ---: | ---: | ---: | ---: | --- |
| Abu Dhabi Grand Prix | 2 / 3 | 3 / 2 | 1 | 1 | No |
| Australian Grand Prix | 1 / 1 | 2 / 9 | 1 | 8 | Yes |

For McLaren in 2025, the better qualifier finished ahead in
**15 of 22 comparable pairs (68.18%)**. Q5 repeats the team-season
counts and percentage on each event row. A team-season with only tied pairs
has a `NULL` percentage. [Full Q5 query](03_queries/query_05_teammate_comparison.sql)

### Q6 — largest qualifying gap to pole among race winners

The query returns the winner with the largest known qualifying gap to pole.

| Event | Season | Driver | Qualifying position | Gap to pole (s) |
| --- | ---: | --- | ---: | ---: |
| Las Vegas Grand Prix | 2025 | Max Verstappen | 2 | 0.323 |

---

## Troubleshooting

**Warehouse unhealthy.** Check `docker compose logs warehouse` for the
PostgreSQL startup error before changing the volume. Recreating the warehouse
volume requires a full ingestion run to restore Bronze, Silver, and Gold.

**`OpenF1 request failed after 4 attempts`** — OpenF1 occasionally rate-limits
or has brief outages; re-run the same command, extraction is safe to retry.
If the underlying error is `401 Unauthorized: "Live F1 session in progress..."`,
OpenF1 blocks its **entire** public API (including past seasons) while any F1
session is live, not just real-time data. Wait for the session to end and
retry — see [`docs/data_model.md`](docs/data_model.md).

**Port already in use** — change `POSTGRES_PORT` / `AIRFLOW_PORT` in `.env`.

**DAG doesn't appear in the Airflow UI, even though services are healthy** —
check `docker compose logs airflow-scheduler` for `PermissionError` on
`/opt/airflow/logs/scheduler/...`. This happens if the volume was initialized
by an older version of `airflow-init`'s startup command (before it re-ran
`chown` after `airflow db migrate`). Fix by re-running `docker compose run
--rm airflow-init` followed by `docker compose restart airflow-scheduler
airflow-webserver` — or simplest, `docker compose down -v` and start fresh.

**Can't connect to PostgreSQL from a GUI client.** Connect to
`localhost:5433` by default, or use `POSTGRES_PORT` from `.env` if you
changed it. Use the warehouse database `f1_warehouse` by default and the
credentials from `POSTGRES_USER` and `POSTGRES_PASSWORD`.

**Airflow Docker task fails with permission denied on `/var/run/docker.sock`.**
Compare the socket's GID with the scheduler's group memberships.

```sh
docker compose exec airflow-scheduler stat -c %g /var/run/docker.sock
docker compose exec airflow-scheduler id
```

If the socket GID is missing from the scheduler's groups, set
`DOCKER_GID` in `.env` to that GID and run `docker compose up -d` to
recreate the Airflow services. If Docker itself is unreachable from Ubuntu
on WSL, check Docker Desktop's integration for Ubuntu and verify
`docker version` shows a server version before troubleshooting container
permissions. [dbt automation](#dbt-automation)

---

## Stopping / exiting the project

Four commands with different effects on containers, data, and images.

| Command | Containers | Project volumes (warehouse, Airflow, DuckDB) | Built images |
|---|---|---|---|
| `docker compose stop` | Stopped, not removed | Kept | Kept |
| `docker compose down` | Removed | Kept | Kept |
| `docker compose down -v` | Removed | **Deleted** | Kept |
| `docker compose down --rmi all -v` | Removed | **Deleted** | **Deleted** |

- **`docker compose stop`** — stops the containers (`warehouse`, `airflow-db`,
  `airflow-scheduler`, `airflow-webserver`) without removing anything. Fastest
  to resume: `docker compose start` brings them back exactly as they were,
  with all your loaded data intact. Good for "I'm done for today, back
  tomorrow."
- **`docker compose down`** — stops and removes the containers themselves
  (and the network), but the named volumes (`warehouse-data`, `airflow-db-data`,
  `airflow-logs`, `duckdb-data`) are untouched, since volumes are a separate resource from
  containers in Docker. Next `docker compose up -d` recreates fresh containers
  that reattach to the same volumes — all your bronze/silver/gold data and
  Airflow history and the DuckDB snapshot are still there.
- **`docker compose down -v`** — same as above, but also **deletes the named
  volumes**, i.e. all loaded data: every row in bronze/silver/gold, and the
  Airflow metadata and logs, plus the automatic DuckDB snapshot. The next
  `docker compose up -d` starts completely from scratch (empty warehouse,
  `airflow-init` re-runs, you'd need to re-trigger the DAG again — it rebuilds
  bronze and gold together).
- **`docker compose down --rmi all -v`** — everything above, plus deletes the
  built images (`...-warehouse`, `...-airflow`, `...-dbt`, `...-duckdb`) too. The next
  `docker compose --profile tools build` rebuilds them from the Dockerfiles
  (a few minutes, mostly downloading base images from cache). Rarely needed —
  only if you want to reclaim the disk space images use, or force a completely
  clean rebuild.

None of these touch your source code or `.env` file — those live on your
filesystem, not in Docker.

---

## LLM disclosure

- https://chatgpt.com/share/6afdac0c-3388-83eb-833c-4e3097449179 
- https://chatgpt.com/share/6b118ea6-59c4-83ed-8405-9bd546686eb5 
- Visual Studio Code fork (Devin IDE) code assistance
