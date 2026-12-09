# Lakehouse vs Warehouse Under Skewed Data — Group 16

**Course:** COSC 5606 — Database Management Systems  
**Group Members:** Yuqi Xiao, Rohit Bhatti, Sahil Kumar  
**Difficulty:** Medium

## 1. Project Overview

This project compares query performance across PostgreSQL, DuckDB, and Apache Spark under balanced and skewed data distributions.

Our main research question is:

**How does data skew affect query performance, and how much can Spark Adaptive Query Execution (AQE) improve performance?**

We use the same datasets and four SQL queries across all three systems to make the comparison more consistent.

PostgreSQL represents a traditional relational database, DuckDB represents an analytical database, and Apache Spark represents a distributed data processing engine with adaptive query optimization.

These systems are used as practical examples of different data processing approaches. They are not complete representations of every warehouse or lakehouse architecture.

## 2. Dataset Generation

**File:** `generate_data.py`

We generate two synthetic datasets using a fixed random seed of 42.

Both datasets use the same table structure and row counts. The main difference is the distribution of lineitems across order keys.

| Property | Balanced | Skewed |
|---|---|---|
| Orders | 20,000 | 20,000 |
| Lineitems | 100,000 | 100,000 |
| Unique order keys | 20,000 | 20,000 |
| Distribution | 5 lineitems per order | Uneven distribution |
| Top 1% order keys | 1% of lineitems | 40% of lineitems |

### Database Tables

**Orders**

- `o_orderkey`
- `o_custkey`
- `o_totalprice`
- `o_orderdate`

**Lineitem**

- `l_orderkey`
- `l_linenumber`
- `l_quantity`
- `l_extendedprice`

### Data Skew

In the balanced dataset, every order has exactly five lineitems.

In the skewed dataset, the first 200 order keys receive 40% of all lineitems. The remaining lineitems are distributed among the other order keys.

This allows us to study how uneven key distributions affect aggregation and join performance.

The datasets use a simplified TPC-H-style structure. They are synthetic datasets, not official TPC-H benchmark data.

### Generated Files

CSV files:

- `data/yuqi/balanced_orders.csv`
- `data/yuqi/balanced_lineitem.csv`
- `data/yuqi/skewed_orders.csv`
- `data/yuqi/skewed_lineitem.csv`

Parquet files are stored in `data/parquet/`.

Delta Lake tables are stored in `data/delta/` — `balanced/` and `skewed/`,
each with `orders` and `lineitem` tables.

To generate the data:

```bash
python generate_data.py
```

## 3. Systems Used

Versions in the final run (2026-11-27, one Windows machine): PostgreSQL 19.0,
DuckDB 1.4.5, PySpark 3.5.7, Delta Lake 3.3.2, Python 3.9.1, Java 17.0.21.1.

### PostgreSQL

PostgreSQL is used to test SQL query performance and measure data loading time and storage size.

Relevant files:

- `sql/postgres/schema_yuqi.sql`
- `sql/postgres/queries_yuqi.sql`
- `sql/postgres/load_and_time_yuqi.sh`
- `sql/postgres/postgres_benchmark.py`

### DuckDB

DuckDB is used to test analytical SQL queries on the same datasets.

Relevant files:

- `load_benchmark_yuqi.py`
- `load_benchmark_duckdb.py`

The scripts support CSV-based and Parquet-based testing.

### Apache Spark

Spark is used to compare query performance with Adaptive Query Execution enabled and disabled.

Relevant files:

- `sql/spark/spark_benchmark_yuqi.py` — CSV tables, AQE off/on
- `sql/spark/delta_benchmark_yuqi.py` — real Delta Lake tables, AQE off/on
- `sql/spark/skew_join_experiment.py` — Q2 with skew-join handling forced on
- `sql/spark/final_query_plan_analysis.py` — saves the Spark query plans

The Spark benchmark uses local execution mode (`local[*]`).

## 4. SQL Benchmark Queries

We use four queries across the three systems.

| Query | Description |
|---|---|
| Q1 | Aggregation using COUNT and SUM |
| Q2 | JOIN and GROUP BY customer |
| Q3 | GROUP BY the skewed order key |
| Q4 | Date filtering, JOIN, and aggregation |

Q1 measures basic aggregation performance.

Q2 measures join and aggregation performance.

Q3 examines how uneven key distribution affects grouping operations. It does not contain a JOIN.

Q4 combines date filtering, joining, and aggregation.

The PostgreSQL query definitions are stored in `sql/postgres/queries_yuqi.sql`.

## 5. Benchmark Method

The planned benchmark procedure is:

1. Load the selected dataset.
2. Run each SQL query once as a warm-up.
3. Execute each query three times.
4. Record execution time in milliseconds.
5. Calculate the median execution time.
6. Save the results to CSV files.
7. Save available SQL execution plans for analysis.

Both balanced and skewed datasets are tested.

Spark is tested with AQE enabled and disabled.

The benchmark results must be collected from actual program execution. No manually invented timing values should be used.

The full workflow was executed and verified on 2026-11-27 on one Windows
machine. All results are in `results/all_benchmark_results.csv` and
summarized in `RESULTS_SUMMARY.md`.

## 6. Running the Project

### Step 1: Install Python Dependencies

```bash
python -m pip install pandas numpy matplotlib duckdb pyarrow pyspark psycopg2-binary
```

PostgreSQL and a compatible Java installation for Spark are also required.

### Step 2: Generate Datasets

```bash
python generate_data.py
```

### Step 3: PostgreSQL Benchmark

Create the PostgreSQL database `lakehouse_yuqi` before running the loading script.

For balanced data:

```bash
bash sql/postgres/load_and_time_yuqi.sh balanced
python sql/postgres/postgres_benchmark.py balanced
```

For skewed data:

```bash
bash sql/postgres/load_and_time_yuqi.sh skewed
python sql/postgres/postgres_benchmark.py skewed
```

The correct dataset must be loaded before each PostgreSQL benchmark.

### Step 4: DuckDB Benchmark

Run the DuckDB CSV benchmark:

```bash
python load_benchmark_yuqi.py
```

The Parquet benchmark is implemented separately:

```bash
python load_benchmark_duckdb.py
```

Check the configured output filenames before running both scripts, because they should not overwrite each other's results.

### Step 5: Spark AQE Benchmark

```bash
python sql/spark/spark_benchmark_yuqi.py
```

This benchmark compares balanced and skewed datasets with AQE enabled and disabled.

For the Delta Lake tables:

```bash
python sql/spark/delta_benchmark_yuqi.py
```

The skew-join experiment and the Spark plan export are:

```bash
python sql/spark/skew_join_experiment.py
python sql/spark/final_query_plan_analysis.py
```

### Step 6: Generate Charts

After the required benchmark result files have been generated:

```bash
python make_charts.py
```

## 7. Benchmark Output Files

All 56 benchmark results are in one file:

- `results/all_benchmark_results.csv`

Per-system result files:

- `results/postgres_results.csv`
- `results/duckdb_results.csv`
- `results/spark_results.csv`
- `results/delta_results.csv` — Spark Delta results

PostgreSQL loading results are saved separately:

- `results/postgres_load_balanced.csv`
- `results/postgres_load_skewed.csv`

Execution plans are stored in `results/query_plans/` (58 files, including Q5)
and `results/final_query_plans/` (64 Spark plans, CSV + Delta).

## 8. Performance Charts

The `make_charts.py` script generates six charts:

1. Query time comparison across systems using balanced data.
2. Query time comparison across systems using skewed data.
3. Spark AQE enabled versus disabled.
4. Data skew effects in PostgreSQL and DuckDB.
5. Spark Delta AQE enabled versus disabled.
6. Spark CSV versus Delta.

The charts are saved in `results/charts/`.

All charts use measured benchmark results from CSV files.

## 9. Important Experimental Limitations

The datasets are synthetic and relatively small.

Spark is configured to run locally, so the results do not represent the performance of a full distributed Spark cluster.

The systems have different execution engines and startup costs. Their results should be interpreted with these differences in mind.

Enabling Spark AQE does not automatically mean that skew join optimization was triggered. Execution plans and runtime behavior must be examined before making that claim.

Q3 tests skewed grouping rather than a skewed join.

## 10. Current Project Status

| Task | Status |
|---|---|
| Dataset generation code | Revised |
| PostgreSQL schema and SQL queries | Reviewed |
| PostgreSQL loading script | Revised |
| PostgreSQL query benchmark | Code prepared |
| DuckDB benchmark scripts | Revised |
| Spark AQE benchmark | Revised |
| Performance chart script | Revised |
| Complete execution and verification | Done (2026-11-27) |
| Final report and presentation | Done — see report/ and presentation/ |

## 11. Next Steps

The report, presentation, and working model are done (see `report/`,
`presentation/`, and `working-model/`). The remaining step is to submit
the final pack.