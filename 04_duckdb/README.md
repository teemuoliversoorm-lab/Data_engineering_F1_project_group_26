# DuckDB bonus (Project_2.md 2.5A — columnar engine)

Optional: never required for the main pipeline to build or run. See the root
[`README.md`](../README.md#duckdb-bonus) for how this fits into the DAGs.

## Running

```sh
docker compose --profile tools build duckdb   # build the image (also builds via the normal `--profile tools build`)
docker compose run --rm duckdb                # refresh the DuckDB copy of gold from PostgreSQL
docker compose run --rm duckdb-compare        # run Q2 and Q4 in both engines, write results below
```

Both commands bind-mount `./04_duckdb/data` into the container, so the
DuckDB file and the results land directly in this folder (committable to
git). The automatic version triggered by the `f1_ingestion` DAG
(`f1_duckdb_refresh`, fired without waiting for it to finish) instead uses an
internal Docker volume, since there's no host path to bind-mount from inside
that container — see `00_dags/f1_duckdb_refresh.py`.

| Command | `/data` inside container is… | Results visible in repo? |
|---|---|---|
| `docker compose run --rm duckdb` | bind mount `./04_duckdb/data` | **Yes** — writes `f1_analytics.duckdb` into `04_duckdb/data/` |
| `docker compose run --rm duckdb-compare` | bind mount `./04_duckdb/data` | **Yes** — writes `results/*.md` into `04_duckdb/data/results/` |
| DAG `f1_duckdb_refresh` (auto or manual trigger) | named volume `<compose-project>_duckdb-data` | **No** — writes into the Docker volume |

Compose creates a separate volume for each project. After upgrading from the
shared `f1-duckdb-data` volume, trigger `f1_duckdb_refresh` to populate the new
volume from PostgreSQL Gold. The previous volume can still be inspected by
its original name.

The refresh reads all five tables from one read-only PostgreSQL snapshot and
commits the DuckDB replacements together. If the copy fails, any prior
DuckDB snapshot stays intact. The comparison writes its Markdown results
before exiting with an error if either query differs between the engines.

After building the DuckDB image and Gold, verify both comparison outcomes
using a disposable Docker volume:

```sh
docker compose run --rm -T -v /data duckdb python - < 04_duckdb/tests/test_snapshot.py
```

DuckDB was added as an optional downstream analytical layer. The refresh scripts replicate five selected PostgreSQL Gold tables into native DuckDB tables: DimEvent, DimDriver, DimTeam, FactDriverEventResult and FactLap. This allows DuckDB to support the selected analytical queries without becoming a dependency of the main ingestion and transformation pipeline.

DuckDB is used as an optional analytical copy of the PostgreSQL Gold layer. Its columnar storage is well suited to the read-heavy query patterns in this project, where queries scan fact-table columns, join them with relatively small dimensions, and perform grouping and aggregation. This fits queries such as Q2, which aggregates position changes by season and team, and Q4, which joins lap-level data with event, driver and race-result data to identify whether the P1 starter retained the lead after lap one using estimated lap-end positions.

PostgreSQL remains the primary warehouse because it supports transactional ingestion, dbt-managed transformations and relational storage for the full Bronze–Silver–Gold workflow. DuckDB is therefore used as a lightweight columnar analytical layer rather than as a replacement for PostgreSQL. In our measurements, PostgreSQL was faster for both tested queries. Given the relatively small dataset, DuckDB's columnar storage advantages may not outweigh query execution overhead. The comparison therefore demonstrates the architectural suitability of DuckDB for analytical workloads rather than a general performance advantage over PostgreSQL.

To validate DuckDB, Q2 and Q4 were executed in both engines, producing identical results. Each query was run once for warm-up and five additional times per engine, with median execution times reported.

The comparison was performed on the 2025–2026 analytical dataset covering 46 events, 963 driver-event results and 66,517 laps. Both engines returned identical results for all 21 Q2 rows and 34 Q4 rows.

| Query | Same result? | Result rows | PostgreSQL median (ms) | DuckDB median (ms) | PostgreSQL EXPLAIN execution (ms) |
|---|---:|---:|---:|---:|---:|
| Q2 - team position change | Yes | 21 | 0.790 | 4.582 | 0.884 |
| Q4 - P1 retained lead after lap 1 | Yes | 34 | 1.315 | 9.702 | 0.852 |

*Table 1. Query execution time comparison. These are small-dataset results,
not a general performance benchmark — see discussion above.*

DuckDB introduces an additional Gold data copy that requires refreshing when PostgreSQL changes. However, it demonstrates that the same dimensional model can support a columnar analytical engine while producing identical results. DuckDB may become more beneficial as data volume and fact-table width increase, but PostgreSQL remains sufficient for the current project.
