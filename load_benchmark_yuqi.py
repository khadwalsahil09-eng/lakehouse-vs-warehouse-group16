from pathlib import Path
import csv
import statistics
import time

import duckdb


BASE = Path(__file__).resolve().parent

DATA_DIR = BASE / "data" / "yuqi"
RESULTS_DIR = BASE / "results"
PLANS_DIR = RESULTS_DIR / "query_plans"


OUT = RESULTS_DIR / "duckdb_csv_results.csv"


DETAIL_OUT = RESULTS_DIR / "yuqi_duckdb_load_and_queries.csv"


LOAD_OUT = RESULTS_DIR / "duckdb_csv_load_results.csv"


QUERIES = {
    "Q1": """
        SELECT COUNT(*), SUM(l_extendedprice)
        FROM lineitem
    """,

    "Q2": """
        SELECT
            o.o_custkey,
            COUNT(*),
            SUM(l.l_extendedprice)
        FROM orders o
        JOIN lineitem l
          ON o.o_orderkey = l.l_orderkey
        GROUP BY o.o_custkey
        ORDER BY 3 DESC
        LIMIT 10
    """,

    "Q3": """
        SELECT
            l.l_orderkey,
            COUNT(*),
            SUM(l.l_extendedprice)
        FROM lineitem l
        GROUP BY l.l_orderkey
        ORDER BY 2 DESC
        LIMIT 10
    """,

    "Q4": """
        SELECT
            COUNT(*),
            SUM(l.l_extendedprice)
        FROM orders o
        JOIN lineitem l
          ON o.o_orderkey = l.l_orderkey
        WHERE o.o_orderdate >= '2024-06-01'
    """
}


def load_dataset(con, dataset):

    orders_file = DATA_DIR / f"{dataset}_orders.csv"
    lineitem_file = DATA_DIR / f"{dataset}_lineitem.csv"


    for file in [orders_file, lineitem_file]:
        if not file.is_file():
            raise FileNotFoundError(
                f"Missing CSV file: {file}"
            )


    start = time.perf_counter()

    con.execute(
        "CREATE TABLE orders AS "
        "SELECT * FROM read_csv_auto(?)",
        [str(orders_file)]
    )

    con.execute(
        "CREATE TABLE lineitem AS "
        "SELECT * FROM read_csv_auto(?)",
        [str(lineitem_file)]
    )

    load_ms = (
        time.perf_counter() - start
    ) * 1000


    orders_count = con.execute(
        "SELECT COUNT(*) FROM orders"
    ).fetchone()[0]

    lineitem_count = con.execute(
        "SELECT COUNT(*) FROM lineitem"
    ).fetchone()[0]


    invalid_keys = con.execute("""
        SELECT COUNT(*)
        FROM lineitem l
        LEFT JOIN orders o
          ON l.l_orderkey = o.o_orderkey
        WHERE o.o_orderkey IS NULL
    """).fetchone()[0]

    if orders_count != 20000:
        raise ValueError(
            f"Expected 20000 orders, "
            f"got {orders_count}"
        )

    if lineitem_count != 100000:
        raise ValueError(
            f"Expected 100000 lineitems, "
            f"got {lineitem_count}"
        )

    if invalid_keys != 0:
        raise ValueError(
            f"Found {invalid_keys} invalid order keys"
        )

    print(
        f"{dataset}: "
        f"{orders_count} orders, "
        f"{lineitem_count} lineitems"
    )

    return {
        "system": "duckdb",
        "dataset": dataset,
        "load_ms": round(load_ms, 4),
        "orders_count": orders_count,
        "lineitem_count": lineitem_count
    }


def benchmark_query(con, dataset, query_name, sql):


    con.execute(sql).fetchall()

    times = []
    detail_rows = []


    for run in range(1, 4):
        start = time.perf_counter()

        con.execute(sql).fetchall()

        elapsed_ms = (
            time.perf_counter() - start
        ) * 1000

        times.append(elapsed_ms)

        detail_rows.append({
            "system": "duckdb",
            "dataset": dataset,
            "query": query_name,
            "run": run,
            "time_ms": round(elapsed_ms, 4)
        })

    median_ms = statistics.median(times)

    summary_row = {
        "dataset": dataset,
        "query": query_name,
        "median_ms": round(median_ms, 4)
    }

    print(
        f"{dataset} {query_name}: "
        f"median = {median_ms:.3f} ms"
    )

    return summary_row, detail_rows


def save_plan(con, dataset, query_name, sql):

    plan_rows = con.execute(
        "EXPLAIN " + sql
    ).fetchall()

    plan_text = "\n\n".join(
        str(row[-1]) for row in plan_rows
    )

    plan_file = (
        PLANS_DIR /
        f"duckdb_csv_{dataset}_{query_name}.txt"
    )

    plan_file.write_text(
        plan_text,
        encoding="utf-8"
    )


def save_csv(filepath, fieldnames, rows):

    with filepath.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as f:

        writer = csv.DictWriter(
            f,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(rows)


def main():


    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    PLANS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    summary_rows = []
    detail_rows = []
    load_rows = []


    for dataset in ["balanced", "skewed"]:


        con = duckdb.connect(":memory:")

        try:

            load_info = load_dataset(
                con, dataset
            )

            load_rows.append(load_info)


            for query_name, sql in QUERIES.items():

                summary, details = benchmark_query(
                    con,
                    dataset,
                    query_name,
                    sql
                )

                summary_rows.append(summary)
                detail_rows.extend(details)


                save_plan(
                    con,
                    dataset,
                    query_name,
                    sql
                )

        finally:
            con.close()


    save_csv(
        OUT,
        [
            "dataset",
            "query",
            "median_ms"
        ],
        summary_rows
    )


    save_csv(
        DETAIL_OUT,
        [
            "system",
            "dataset",
            "query",
            "run",
            "time_ms"
        ],
        detail_rows
    )


    save_csv(
        LOAD_OUT,
        [
            "system",
            "dataset",
            "load_ms",
            "orders_count",
            "lineitem_count"
        ],
        load_rows
    )

    print("\nDuckDB CSV benchmark completed!")

    print(f"Summary: {OUT}")
    print(f"Detailed results: {DETAIL_OUT}")
    print(f"Loading results: {LOAD_OUT}")
    print(f"Query plans: {PLANS_DIR}")


if __name__ == "__main__":
    main()
