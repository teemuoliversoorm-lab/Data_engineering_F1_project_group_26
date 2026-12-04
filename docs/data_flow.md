# Data flow: OpenF1 → bronze → silver → gold

How data moves through the pipeline, which tables feed which, and how key
fields (`season`, `round_number`, `session_type`, driver/team identity) change
shape at each stage. For field-level detail see
[`data_model.md`](data_model.md); for the business queries see
[`../03_queries/`](../03_queries/).

---

## 1. End-to-end view (orchestration)

```mermaid
flowchart TB
    subgraph SRC["OpenF1 API"]
        EP["sessions · meetings · laps ·<br/>session_result · drivers ·<br/>position · starting_grid"]
    end

    subgraph DAG["Airflow DAG · f1_ingestion"]
        PLAN["plan_sessions<br/>builds work list of<br/>(season, round, session)"]
        subgraph ING["ingest_session — mapped once per batch"]
            EX["extract<br/>API calls + adapt()"]
            CH["check<br/>data-quality gate"]
            LD["load<br/>single transaction"]
        end
        BLD["build_warehouse<br/>DockerOperator → dbt build"]
        TRG["trigger_duckdb_refresh<br/>fire-and-forget"]
        REP["report_status<br/>leaf — fails run if upstream failed"]
    end

    subgraph BRZ["PostgreSQL · schema bronze"]
        BSR[("session_results")]
        BLP[("laps")]
        BOS[("openf1_sessions")]
    end

    subgraph XFM["dbt build"]
        SLV["silver.session_results<br/>silver.laps — views, typed columns"]
        GLD["gold.* — tables"]
    end

    QRY["03_queries/*.sql<br/>run on PostgreSQL gold"]

    subgraph DUCK["DAG · f1_duckdb_refresh (bonus)"]
        DK["copy 5 gold tables to DuckDB<br/>compare Q2 and Q4 results"]
    end

    EP --> EX
    PLAN --> ING
    BSR -. "already loaded? skip" .-> PLAN
    EX --> CH --> LD
    LD --> BSR
    LD --> BLP
    LD --> BOS
    ING --> BLD --> TRG --> REP
    BLD --> XFM
    BSR --> SLV
    BLP --> SLV
    SLV --> GLD
    GLD --> QRY
    TRG -. "queues bonus run" .-> DUCK
    GLD --> DK
```

How to read the diagram: rectangles are Airflow tasks or processing steps,
cylinders are PostgreSQL tables, solid arrows are data or task order, dotted
arrows are lookups or triggers.

**What a weekly rerun does.** Each session is its own batch keyed by
`(season, round_number, session_type)`. Loading a batch deletes that batch's
old rows and inserts the new ones inside one transaction, so running the same
session again gives exactly the same rows, never duplicates. Normally
`plan_sessions` skips loaded batches, so a rerun only touches new rounds.
`dbt build` then rebuilds gold from everything in bronze.

`plan_sessions` emits the work list (it reads `bronze.session_results` to skip
sessions that are already loaded, so a weekly run only fetches new rounds); `.expand()` turns each item into its own
`extract → check → load` chain. `build_warehouse` runs `dbt build` once after
all sessions are attempted (`all_done` — partial data still reaches gold).
`trigger_duckdb_refresh` fires the bonus `f1_duckdb_refresh` DAG only after a
successful build; `report_status` is the leaf that turns any upstream failure
into a failed run.

## 2. Table lineage: bronze → silver → gold

```mermaid
flowchart LR
    subgraph BRONZE["bronze — adapted rows + JSONB payloads"]
        SR[("session_results<br/>season · round_number · session_type<br/>driver_number · driver_id · team_id<br/>source_record JSONB · metadata JSONB")]
        LP[("laps<br/>batch key + driver_number + lap_number<br/>source_record JSONB · metadata JSONB")]
        AR[("openf1_sessions<br/>meeting_key · session_key<br/>endpoint_records JSONB")]
    end

    subgraph SILVER["silver — views, typed columns"]
        SSR["session_results<br/>JSONB flattened to typed columns<br/>+ event fields lifted from metadata"]
        SLP["laps<br/>lap fields + driver_id/team_id<br/>(joined from session_results)"]
    end

    subgraph GOLD["gold — tables, star schema"]
        DE["dimevent"]
        DD["dimdriver"]
        DT["dimteam"]
        DA["dimdriverteamassignment<br/>Type 2 SCD"]
        FR["factdrivereventresult<br/>grain: driver × event"]
        FL["factlap<br/>grain: event × driver × session × lap"]
    end

    SR --> SSR
    LP --> SLP
    SSR --> SLP
    SSR --> DE
    SSR --> DD
    SSR --> DT
    SSR --> DA
    SSR --> FR
    DE --> FR
    DD --> FR
    DT --> FR
    DE --> FL
    DD --> FL
    DT --> FL
    SLP --> FL
```

Grain of each fact (one row per ...):

| Fact | One row per | Unique key |
|---|---|---|
| `factdrivereventresult` | driver in the main race of an event (qualifying columns joined on) | `eventkey`, `driverkey` |
| `factlap` | driver, lap and session (Q or R) of an event | `eventkey`, `driverkey`, `sessiontype`, `lapnumber` |

### Data volume

Measured on 2 December 2026, after loading the 2025 and 2026 seasons
(92 sessions). Row counts come from `pg_stat_user_tables`, so they are
estimates.

| Layer | Table | Approx. rows | Total size |
|---|---|---:|---:|
| bronze | `laps` | 66,517 | 52 MB |
| bronze | `session_results` | 1,767 | 2.4 MB |
| bronze | `openf1_sessions` | 92 | 4.8 MB |
| silver | `laps`, `session_results` | views | no storage |
| gold | `factlap` | 66,517 | 17 MB |
| gold | `factdrivereventresult` | 963 | 376 kB |
| gold | `dimevent` | 46 | 48 kB |
| gold | `dimdriver` | 26 | 48 kB |
| gold | `dimteam` | 12 | 32 kB |
| gold | `dimdriverteamassignment` | 34 | 48 kB |

The whole warehouse is roughly 75 MB. `bronze.laps` is the largest table
because each row keeps the full source JSON plus the session metadata. To
reproduce the numbers:

```sql
SELECT schemaname, relname,
       pg_size_pretty(pg_total_relation_size(relid)) AS total,
       n_live_tup AS approx_rows
FROM pg_stat_user_tables
ORDER BY pg_total_relation_size(relid) DESC;
```

Key points:

- **Silver models are views** (`+materialized: view`) — typed projections,
  no storage. **Gold models are tables.**
- `silver.laps` joins `bronze.laps` back to `silver.session_results` on
  `(season, round_number, session_type, driver_number)` to recover
  `driver_id`/`team_id` — bronze.laps doesn't store them itself.
- `factdrivereventresult` reads **both** session types from
  `silver.session_results`: race (`R`) rows form the base, qualifying (`Q`)
  rows are left-joined on `(season, round_number, driver_id)` for the
  qualifying columns. There is no `session_type` column in the fact — the Q/R
  merge already happened.
- `factlap` is the only gold model fed by `silver.laps`; everything else
  traces back to `silver.session_results`.

## 3. How key fields move between stages

| Field | OpenF1 / DAG | bronze | silver | gold |
|---|---|---|---|---|
| `season` | `session.year` / DAG param | `season` int | `season` | `dimevent.season`; embedded in `eventkey` |
| `round_number` | **derived** — 1-based index of the race in OpenF1's date-sorted calendar (OpenF1 has no round field) | `round_number` on all 3 tables | passes through | `dimevent.roundnumber` column **and** inside `eventkey = 'event:'‖season‖':'‖round`. Facts carry only `eventkey` — join `dimevent` to recover the round |
| `session_type` | DAG param `'Q'`/`'R'` | `session_type` | `session_type` | `factlap.sessiontype` → `'Qualifying'`/`'Race'`; `factdrivereventresult` splits Q vs R via CTEs instead of a column |
| driver number | `driver_number` | `driver_number` (text) | `driver_number` | `dimdriver.drivernumber` (int) — the driver's **most recent** number only; a driver who changed number shows just the latest |
| driver identity | `drivers.full_name` → normalized slug | `driver_id` = `openf1:<slug>` | `driver_id` | `driverkey` = `'driver:'‖driver_id` on dims and facts |
| team identity | `drivers.team_name` → normalized slug | `team_id` = `openf1:<slug>` | `team_id` | `teamkey` = `'team:'‖team_id` |
| event identity | `meeting_key`, `session_key`, derived round | batch key columns + `metadata` JSONB | `event_name`, `country`, `circuit_name`, `session_date`, `event_date` lifted out of `metadata` | `eventkey` surrogate key |
| lap measures | `laps` endpoint | `bronze.laps.source_record` | `lap_time`, `lap_position`, `track_status`, … | `factlap` columns |
| result measures | `session_result` endpoint | `bronze.session_results.source_record` | `position`, `grid_position`, `points`, `q1–q3_seconds`, `status`, … | `factdrivereventresult` columns |

Identity derivation, in one picture:

```mermaid
flowchart LR
    FN["drivers.full_name<br/>+ driver_number"] -->|"normalize → slug"| DID["driver_id<br/>openf1:max_verstappen"]
    TN["drivers.team_name"] -->|"normalize → slug"| TID["team_id<br/>openf1:red_bull_racing"]
    SR["season + round_number"] --> EK["eventkey<br/>event:2025:17"]
    DID --> DK["driverkey<br/>driver:openf1:…"]
    TID --> TK["teamkey<br/>team:openf1:…"]
```

## 4. Dead ends and special cases

- **`bronze.openf1_sessions` is an archive, not a pipeline stage.** `load`
  upserts one row per `(season, round_number, session_type)` containing the
  raw OpenF1 endpoint responses (`meetings`, `sessions`, `laps`,
  `session_result`, `drivers`, plus `position`/`starting_grid` for races).
  Two details: `sessions` holds **all** of the meeting's sessions, not just
  this one, so that data repeats between the Q and R rows; and
  `starting_grid` is keyed by session key, because a grid can come from the
  qualifying session. **No dbt model reads it** — it exists for traceability
  and debugging. The Bronze archive lets you trace a warehouse result back to the data OpenF1 supplied. That matters because the pipeline renames fields, converts values, and combines records from several endpoints before dbt builds Gold. The archive keeps the original records and their meeting and session IDs so you can check what happened along the way. 
  The only code consumer is
  `ingestion.cli backfill-source-records`, which uses it to find
  already-loaded sessions missing their archive. If a load payload has no
  original records (legacy path), `load` deletes that session's archive row
  instead of leaving a stale one. Query it directly for source verification
  (example in `data_model.md`).
- **`dimdriverteamassignment` is a dead end.** No fact table, no query in
  `03_queries/` and no DuckDB table uses it. It records team history
  (effective/expiration dates) but nothing downstream reads it. It exists because team membership might change mid-season and it can be important solving future problems.
- **`KNOWN_MISSING_LAPS`** (`01_ingestion/quality.py`): sessions where
  OpenF1 permanently lacks lap data (currently only Baku 2025 qualifying)
  load with zero laps — `extract`/`check` allow empty laps *only* for listed
  batches, and `session_result` still must be present. Every other session
  treats empty laps as an error.
- **Q/R asymmetry in gold**: `dimdriverteamassignment` prefers the `R` row
  when Q and R disagree about a driver's team within an event
  (`session_type desc` ordering).
- **DuckDB sidecar** copies five gold tables (`dimevent`, `dimdriver`,
  `dimteam`, `factdrivereventresult`, `factlap`) — it does not copy
  `dimdriverteamassignment` or anything from bronze/silver.
