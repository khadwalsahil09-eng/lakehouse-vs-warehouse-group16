# Lakehouse vs Warehouse — Submission (Group 16)

Course: COSC 5606 — Database Management Systems
Group 16: Yuqi Xiao, Rohit Bhatti, Sahil Kumar (5156871)
Dataset: 20,000 orders / 100,000 lineitems, seed 42. Balanced: 5 lineitems per order.
Skewed: 1% of order keys hold 40% of lineitems (max 200/key, min 3/key).
Orders total: $101,536,324.63 (same on both datasets).
Method: same Q1-Q4 SQL on all systems, median of 3 runs. Final rerun 2026-11-27 on
one Windows machine: PostgreSQL 19.0 (64-bit), DuckDB 1.4.5, PySpark 3.5.7 +
Delta Lake 3.3.2, Python 3.9.1, Java 17.0.21.1. 56 results in
results/all_benchmark_results.csv.

## Median query times (ms) — Q1 | Q2 | Q3 | Q4

| System | Dataset | Q1 | Q2 | Q3 | Q4 |
|---|---|---|---|---|---|
| PostgreSQL | balanced | 5.20 | 22.68 | 18.66 | 7.83 |
| PostgreSQL | skewed | 5.14 | 23.59 | 17.21 | 9.40 |
| DuckDB Parquet | balanced | 0.30 | 4.85 | 4.06 | 1.46 |
| DuckDB Parquet | skewed | 0.36 | 4.83 | 4.87 | 1.66 |
| DuckDB CSV | balanced | 0.27 | 4.57 | 3.59 | 1.62 |
| DuckDB CSV | skewed | 0.25 | 4.68 | 4.68 | 1.68 |
| Spark CSV AQE off | balanced | 161.81 | 631.60 | 552.96 | 298.63 |
| Spark CSV AQE off | skewed | 111.33 | 670.87 | 488.28 | 155.93 |
| Spark CSV AQE on | balanced | 171.45 | 496.37 | 466.79 | 202.71 |
| Spark CSV AQE on | skewed | 111.98 | 516.77 | 362.83 | 172.48 |
| Spark Delta AQE off | balanced | 147.23 | 484.97 | 372.12 | 208.40 |
| Spark Delta AQE off | skewed | 110.20 | 467.95 | 498.10 | 171.84 |
| Spark Delta AQE on | balanced | 124.53 | 461.61 | 297.17 | 185.79 |
| Spark Delta AQE on | skewed | 109.28 | 328.58 | 279.89 | 189.11 |

Q1 count+sum | Q2 join+group by customer | Q3 group by order key | Q4 filter+join+agg.

## Findings
- DuckDB is fastest on every query.
- Skew barely moves PostgreSQL (Q4 +20%, Q3 -8%); DuckDB Q3 is 20% slower under skew.
- Spark AQE on cuts Q2/Q3 by 16-26% on CSV (up to 44% on Delta skewed Q3),
  but not every query — Q1 is slower with AQE on.
- Delta beats CSV on Spark on most cells (up to 36% faster on Q2 skewed, AQE on).
- Q5 (PostgreSQL only, aggregate over l_orderkey 1-200): the plan changes under
  skew — Index Scan (cost 42, 0.138 ms) vs Bitmap Heap Scan (cost 2,183, 5.054 ms).
- Skew-join experiment: skew-join handling did NOT trigger in any of the 4 runs
  (Q2, AQE on, CSV/Delta x balanced/skewed) — the hottest key is too small
  relative to a partition for AQE to detect it.

## Contents
- README.md — project workflow
- report/ — FINAL report (Word + PDF, 18 pages) and IEEE version (PDF)
- presentation/ — FINAL deck (14 slides) + speaking script
- working-model/ — lakehouse_demo.py (Streamlit demo, FINAL numbers + Delta)
- generate_data.py, load_benchmark_yuqi.py, load_benchmark_duckdb.py, make_charts.py
- sql/postgres/, sql/spark/, sql/duckdb/ — queries, schema, benchmark scripts
  (incl. sql/spark/delta_benchmark_yuqi.py and skew_join_experiment.py)
- data/yuqi/ (CSV), data/parquet/ (Parquet), data/delta/ (Delta tables, 4)
- results/ — all_benchmark_results.csv (56 results), delta_results.csv,
  postgres_results.csv, duckdb_parquet_results.csv, duckdb_csv_results.csv,
  spark_results.csv, charts/chart1-6.png, query_plans/ (58 files, incl. Q5),
  final_query_plans/ (64 Spark plans), skew_join_experiment/
- Note: DuckDB Parquet and CSV benchmarks write separate result files
  (duckdb_parquet_results.csv / duckdb_csv_results.csv) so they cannot overwrite each other.
