import os
import csv
from pathlib import Path


os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

import spark_benchmark_yuqi as benchmark


BASE = Path(__file__).resolve().parents[2]

DATA = BASE / "data" / "yuqi"
DELTA = BASE / "data" / "delta"
RESULTS = BASE / "results"
PLANS = RESULTS / "query_plans" / "delta"

DELTA.mkdir(parents=True, exist_ok=True)
RESULTS.mkdir(parents=True, exist_ok=True)
PLANS.mkdir(parents=True, exist_ok=True)


benchmark.PLANS = PLANS

OUT = RESULTS / "delta_results.csv"


def create_delta_tables(spark, dataset):

    for table in ["orders", "lineitem"]:

        csv_file = DATA / f"{dataset}_{table}.csv"
        delta_path = DELTA / dataset / table


        df = spark.read.csv(
            str(csv_file),
            header=True,
            inferSchema=True
        )


        df.write.format("delta")\
            .mode("overwrite")\
            .save(str(delta_path))


        if not DeltaTable.isDeltaTable(
            spark, str(delta_path)
        ):
            raise RuntimeError("Invalid Delta table")

        print(f"Created Delta table: {delta_path}")


def load_delta_dataset(spark, dataset):

    orders = spark.read.format("delta").load(
        str(DELTA / dataset / "orders")
    )

    lineitem = spark.read.format("delta").load(
        str(DELTA / dataset / "lineitem")
    )


    orders_count = orders.count()
    lineitem_count = lineitem.count()

    hot_count = lineitem.filter(
        "l_orderkey BETWEEN 1 AND 200"
    ).count()

    print(f"\nDataset: {dataset}")
    print(f"Orders: {orders_count}")
    print(f"Lineitems: {lineitem_count}")
    print(f"Hot key share: "
          f"{hot_count / lineitem_count:.2%}")

    assert orders_count == 20000
    assert lineitem_count == 100000
    assert hot_count == (
        1000 if dataset == "balanced" else 40000
    )

    orders.createOrReplaceTempView("orders")
    lineitem.createOrReplaceTempView("lineitem")


def main():

    builder = (
        SparkSession.builder
        .appName("Delta-Lake-Benchmark")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(
        builder
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    all_results = []

    try:

        for dataset in ["balanced", "skewed"]:

            create_delta_tables(spark, dataset)

        for dataset in ["balanced", "skewed"]:

            load_delta_dataset(spark, dataset)

            aqe_order = (
                [False, True]
                if dataset == "balanced"
                else [True, False]
            )

            for aqe_enabled in aqe_order:


                results = benchmark.run_benchmark(
                    spark,
                    dataset,
                    aqe_enabled
                )

                for row in results:
                    row["system"] = "spark_delta"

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

        print("\nDelta Lake benchmark completed!")
        print(f"Results saved to: {OUT}")
        print(f"Query plans saved to: {PLANS}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
