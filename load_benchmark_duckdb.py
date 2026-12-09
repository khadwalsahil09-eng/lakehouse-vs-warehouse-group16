from pathlib import Path
import csv
import time
import statistics
import duckdb


BASE = Path(__file__).resolve().parent
PARQUET = BASE / "data" / "parquet"
RESULTS = BASE / "results"
PLANS = RESULTS / "query_plans"

RESULTS.mkdir(parents=True, exist_ok=True)
PLANS.mkdir(parents=True, exist_ok=True)

SUMMARY_FILE = RESULTS / "duckdb_parquet_results.csv"
DETAIL_FILE = RESULTS / "duckdb_parquet_details.csv"


QUERIES = {
    "Q1": """
        SELECT COUNT(*), SUM(l_extendedprice)
        FROM lineitem
    """,

    "Q2": """
        SELECT o.o_custkey, COUNT(*), SUM(l.l_extendedprice)
        FROM orders o
        JOIN lineitem l
          ON o.o_orderkey = l.l_orderkey
        GROUP BY o.o_custkey
        ORDER BY 3 DESC
        LIMIT 10
    """,

    "Q3": """
        SELECT l.l_orderkey, COUNT(*), SUM(l.l_extendedprice)
        FROM lineitem l
        GROUP BY l.l_orderkey
        ORDER BY 2 DESC
        LIMIT 10
    """,

    "Q4": """
        SELECT COUNT(*), SUM(l.l_extendedprice)
        FROM orders o
        JOIN lineitem l
          ON o.o_orderkey = l.l_orderkey
        WHERE o.o_orderdate >= '2024-06-01'
    """
}


def load_dataset(con, dataset):
    orders_file = PARQUET / f"{dataset}_orders.parquet"
    lineitem_file = PARQUET / f"{dataset}_lineitem.parquet"

    for file in [orders_file, lineitem_file]:
        if not file.exists():
            raise FileNotFoundError(
                f"Missing Parquet file: {file}"
            )

    start = time.perf_counter()

    con.execute(
        "CREATE TABLE orders AS "
        "SELECT * FROM read_parquet(?)",
        [str(orders_file)]
    )

    con.execute(
        "CREATE TABLE lineitem AS "
        "SELECT * FROM read_parquet(?)",
        [str(lineitem_file)]
    )

    load_ms = (time.perf_counter() - start) * 1000

    orders_count = con.execute(
        "SELECT COUNT(*) FROM orders"
    ).fetchone()[0]

    lineitem_count = con.execute(
        "SELECT COUNT(*) FROM lineitem"
    ).fetchone()[0]

    if orders_count != 20000 or lineitem_count != 100000:
        raise ValueError(
            f"Unexpected row counts: "
            f"{orders_count} orders, "
            f"{lineitem_count} lineitems"
        )

    return load_ms, orders_count, lineitem_count


summary_rows = []
detail_rows = []

for dataset in ["balanced", "skewed"]:


    con = duckdb.connect(":memory:")

    try:
        load_ms, orders_count, lineitem_count = (
            load_dataset(con, dataset)
        )

        print(f"\nDataset: {dataset}")
        print(f"Orders: {orders_count}")
        print(f"Lineitems: {lineitem_count}")
        print(f"Load time: {load_ms:.2f} ms")

        for query_name, sql in QUERIES.items():


            con.execute(sql).fetchall()

            samples = []


            for run in range(1, 4):
                start = time.perf_counter()

                con.execute(sql).fetchall()

                elapsed_ms = (
                    time.perf_counter() - start
                ) * 1000

                samples.append(elapsed_ms)

                detail_rows.append({
                    "system": "duckdb-parquet",
                    "dataset": dataset,
                    "query": query_name,
                    "run": run,
                    "time_ms": round(elapsed_ms, 4),
                    "load_ms": round(load_ms, 4)
                })

            median_ms = statistics.median(samples)

            summary_rows.append({
                "dataset": dataset,
                "query": query_name,
                "median_ms": round(median_ms, 4)
            })

            print(
                f"{query_name}: "
                f"median {median_ms:.3f} ms"
            )


            plan = con.execute(
                "EXPLAIN " + sql
            ).fetchall()

            plan_text = "\n\n".join(
                str(row[-1]) for row in plan
            )

            plan_file = (
                PLANS /
                f"duckdb_parquet_{dataset}_{query_name}.txt"
            )

            plan_file.write_text(
                plan_text,
                encoding="utf-8"
            )

    finally:
        con.close()


with SUMMARY_FILE.open(
    "w", newline="", encoding="utf-8"
) as f:

    writer = csv.DictWriter(
        f,
        fieldnames=[
            "dataset",
            "query",
            "median_ms"
        ]
    )

    writer.writeheader()
    writer.writerows(summary_rows)


with DETAIL_FILE.open(
    "w", newline="", encoding="utf-8"
) as f:

    writer = csv.DictWriter(
        f,
        fieldnames=[
            "system",
            "dataset",
            "query",
            "run",
            "time_ms",
            "load_ms"
        ]
    )

    writer.writeheader()
    writer.writerows(detail_rows)


print("\nDuckDB Parquet benchmark completed!")
print(f"Summary: {SUMMARY_FILE}")
print(f"Details: {DETAIL_FILE}")
print(f"Query plans: {PLANS}")
