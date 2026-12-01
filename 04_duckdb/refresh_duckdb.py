import os

import duckdb
import pandas as pd
import psycopg


TABLES = [
    "dimevent",
    "dimdriver",
    "dimteam",
    "factdrivereventresult",
    "factlap",
]

with psycopg.connect(
    host=os.environ.get("PGHOST", "warehouse"),
    port=os.environ.get("PGPORT", "5432"),
    dbname=os.environ.get("PGDATABASE", "f1_warehouse"),
    user=os.environ.get("PGUSER", "f1"),
    password=os.environ["PGPASSWORD"],
) as pg, duckdb.connect("/data/f1_analytics.duckdb") as duck:
    pg.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    duck.begin()

    for table in TABLES:
        with pg.cursor() as cursor:
            cursor.execute(f"SELECT * FROM gold.{table}")
            df = pd.DataFrame.from_records(
                cursor.fetchall(),
                columns=[column.name for column in cursor.description],
                coerce_float=True,
            )

        duck.register("source_df", df)
        duck.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM source_df")
        duck.unregister("source_df")
        print(f"{table}: {len(df)} rows staged")

    duck.commit()

print("DuckDB refresh complete.")
