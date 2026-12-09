import csv
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession


BASE = Path(__file__).resolve().parents[2]
DATA = BASE / "data" / "yuqi"
RESULTS = BASE / "results"
PLANS = RESULTS / "query_plans"

RESULTS.mkdir(parents=True, exist_ok=True)
PLANS.mkdir(parents=True, exist_ok=True)

OUT = RESULTS / "spark_results.csv"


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


def load_dataset(spark, dataset):
    orders_file = DATA / f"{dataset}_orders.csv"
    lineitem_file = DATA / f"{dataset}_lineitem.csv"

    for file in [orders_file, lineitem_file]:
        if not file.exists():
            raise FileNotFoundError(f"Missing file: {file}")

    orders = spark.read.csv(
        str(orders_file),
        header=True,
        inferSchema=True
    )

    lineitem = spark.read.csv(
        str(lineitem_file),
        header=True,
        inferSchema=True
    )

    orders.createOrReplaceTempView("orders")
    lineitem.createOrReplaceTempView("lineitem")

    print(f"\nLoaded dataset: {dataset}")


def run_benchmark(spark, dataset, aqe_enabled):
    spark.conf.set(
        "spark.sql.adaptive.enabled",
        "true" if aqe_enabled else "false"
    )

    aqe_label = "on" if aqe_enabled else "off"
    results = []

    for query_name, sql in QUERIES.items():


        spark.sql(sql).collect()

        times = []


        for run in range(1, 4):
            start = time.perf_counter()

            spark.sql(sql).collect()

            elapsed_ms = (
                time.perf_counter() - start
            ) * 1000

            times.append(elapsed_ms)

        median_ms = statistics.median(times)

        print(
            f"{dataset} AQE={aqe_label} "
            f"{query_name}: {median_ms:.3f} ms"
        )

        results.append({
            "system": "spark",
            "dataset": dataset,
            "aqe": aqe_label,
            "query": query_name,
            "median_ms": round(median_ms, 4),
            "runs_ms": ";".join(
                f"{t:.4f}" for t in times
            )
        })


        plan = spark.sql(
            "EXPLAIN FORMATTED " + sql
        ).collect()

        plan_text = "\n".join(
            str(row[0]) for row in plan
        )

        plan_file = (
            PLANS /
            f"spark_{dataset}_{aqe_label}_{query_name}.txt"
        )

        plan_file.write_text(
            plan_text,
            encoding="utf-8"
        )

    return results


def main():

    spark = (
        SparkSession.builder
        .appName("Lakehouse-vs-Warehouse")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    all_results = []

    try:
        for dataset in ["balanced", "skewed"]:

            load_dataset(spark, dataset)


            if dataset == "balanced":
                aqe_order = [False, True]
            else:
                aqe_order = [True, False]

            for aqe_enabled in aqe_order:
                results = run_benchmark(
                    spark,
                    dataset,
                    aqe_enabled
                )

                all_results.extend(results)


        with OUT.open(
            "w",
            newline="",
            encoding="utf-8"
        ) as f:

            writer = csv.DictWriter(
                f,
                fieldnames=[
                    "system",
                    "dataset",
                    "aqe",
                    "query",
                    "median_ms",
                    "runs_ms"
                ]
            )

            writer.writeheader()
            writer.writerows(all_results)

        print("\nSpark benchmark completed!")
        print(f"Results saved to: {OUT}")
        print(f"Query plans saved to: {PLANS}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
