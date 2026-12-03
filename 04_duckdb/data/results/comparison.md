# PostgreSQL vs DuckDB

| Query | Same result? | Result rows | PostgreSQL median (ms) | DuckDB median (ms) | PostgreSQL EXPLAIN execution (ms) |
|---|---:|---:|---:|---:|---:|
| Q2 - team position change | Yes | 21 | 0.790 | 4.582 | 0.884 |
| Q4 - P1 retained lead after lap 1 | Yes | 34 | 1.315 | 9.702 | 0.852 |
