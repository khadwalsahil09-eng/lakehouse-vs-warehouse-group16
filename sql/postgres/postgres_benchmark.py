import argparse
import csv
import os
import re
import statistics
import time
from pathlib import Path

import psycopg2


BASE = Path(__file__).resolve().parents[2]
SQL_FILE = BASE / "sql" / "postgres" / "queries_yuqi.sql"
RESULTS = BASE / "results"
PLANS = RESULTS / "query_plans"
OUTPUT = RESULTS / "postgres_results.csv"


def load_queries():
    text = SQL_FILE.read_text(encoding="utf-8")


    statements = [
        part.strip()
        for part in text.split(";")
        if part.strip()
    ]

    queries = {}

    for part in statements:

        lines = [
            line for line in part.splitlines()
            if not line.strip().startswith("--")
        ]

        sql = "\n".join(lines).strip()

        if sql:
            queries[f"Q{len(queries) + 1}"] = sql

    if len(queries) != 4:
        raise ValueError(
            f"Expected 4 queries, found {len(queries)}"
        )

    return queries


def benchmark_query(conn, query, runs=3):
    times = []

    with conn.cursor() as cur:

        cur.execute(query)
        cur.fetchall()


        for _ in range(runs):
            start = time.perf_counter()

            cur.execute(query)
            cur.fetchall()

            elapsed_ms = (
                time.perf_counter() - start
            ) * 1000

            times.append(elapsed_ms)

    return statistics.median(times), times


def save_plan(conn, dataset, name, query):
    with conn.cursor() as cur:
        cur.execute("EXPLAIN " + query)
        plan = "\n".join(row[0] for row in cur.fetchall())

    path = PLANS / f"postgres_{dataset}_{name}.txt"
    path.write_text(plan, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "dataset",
        choices=["balanced", "skewed"]
    )
    args = parser.parse_args()

    RESULTS.mkdir(parents=True, exist_ok=True)
    PLANS.mkdir(parents=True, exist_ok=True)

    queries = load_queries()


    conn = psycopg2.connect(
        dbname=os.getenv("PGDATABASE", "lakehouse_yuqi"),
        host=os.getenv("PGHOST", "localhost"),
        port=os.getenv("PGPORT", "5432"),
        user=os.getenv("PGUSER") or None,
        password=os.getenv("PGPASSWORD") or None
    )

    try:
        conn.autocommit = True


        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM orders")
            orders_count = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM lineitem")
            lineitem_count = cur.fetchone()[0]

        if orders_count != 20000 or lineitem_count != 100000:
            raise ValueError(
                "Unexpected row counts. "
                f"orders={orders_count}, "
                f"lineitem={lineitem_count}"
            )


        with conn.cursor() as cur:
            cur.execute("ANALYZE orders")
            cur.execute("ANALYZE lineitem")

        new_rows = []

        for name, query in queries.items():
            median_ms, times = benchmark_query(
                conn, query
            )

            save_plan(conn, args.dataset, name, query)

            print(
                f"{args.dataset} {name}: "
                f"{median_ms:.3f} ms"
            )

            new_rows.append({
                "system": "postgres",
                "dataset": args.dataset,
                "query": name,
                "median_ms": round(median_ms, 4),
                "runs_ms": ";".join(
                    f"{t:.4f}" for t in times
                )
            })


        existing_rows = []

        if OUTPUT.exists():
            with OUTPUT.open(
                "r", newline="", encoding="utf-8"
            ) as f:
                existing_rows = list(csv.DictReader(f))

        existing_rows = [
            row for row in existing_rows
            if row["dataset"] != args.dataset
        ]

        with OUTPUT.open(
            "w", newline="", encoding="utf-8"
        ) as f:
            writer = csv.DictWriter(
                f,
                fieldnames=[
                    "system",
                    "dataset",
                    "query",
                    "median_ms",
                    "runs_ms"
                ]
            )
            writer.writeheader()
            writer.writerows(existing_rows + new_rows)

        print(f"\nSaved results to: {OUTPUT}")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
