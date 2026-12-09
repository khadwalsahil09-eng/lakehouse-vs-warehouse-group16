import os
import io
import csv
import re
from pathlib import Path
from contextlib import redirect_stdout

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from spark_benchmark_yuqi import QUERIES


BASE = Path(__file__).resolve().parents[2]

DATA = BASE / "data" / "yuqi"
DELTA = BASE / "data" / "delta"

OUT = BASE / "results" / "skew_join_experiment"
OUT.mkdir(parents=True, exist_ok=True)

QUERY = QUERIES["Q2"]


CONFIG = {
    "spark.sql.adaptive.enabled": "true",


    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",


    "spark.sql.join.preferSortMergeJoin": "true",


    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.forceOptimizeSkewedJoin": "true",


    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "16384",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "3",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "8192",


    "spark.sql.shuffle.partitions": "20",


    "spark.sql.adaptive.coalescePartitions.enabled": "false",
    "spark.sql.adaptive.localShuffleReader.enabled": "false",


    "spark.sql.debug.maxToStringFields": "1000"
}


def load_dataset(spark, system, dataset):

    spark.catalog.clearCache()

    for table in ["orders", "lineitem"]:

        if system == "spark_csv":

            path = DATA / f"{dataset}_{table}.csv"

            df = spark.read.csv(
                str(path),
                header=True,
                inferSchema=True
            )

        else:

            path = DELTA / dataset / table

            if not (path / "_delta_log").exists():
                raise FileNotFoundError(
                    f"Missing Delta table: {path}"
                )

            df = spark.read.format("delta").load(
                str(path)
            )


        df = df.repartition(8)

        df.createOrReplaceTempView(table)

    orders_count = spark.table("orders").count()

    lineitem_count = spark.table("lineitem").count()

    hot_count = (
        spark.table("lineitem")
        .filter("l_orderkey BETWEEN 1 AND 200")
        .count()
    )

    expected_hot = (
        1000 if dataset == "balanced" else 40000
    )

    assert orders_count == 20000
    assert lineitem_count == 100000
    assert hot_count == expected_hot

    print(f"\nSystem: {system}")
    print(f"Dataset: {dataset}")
    print(f"Orders: {orders_count}")
    print(f"Lineitems: {lineitem_count}")
    print(f"Hot key share: {hot_count / lineitem_count:.2%}")


def get_formatted_plan(df):

    buffer = io.StringIO()

    with redirect_stdout(buffer):
        df.explain(mode="formatted")

    return buffer.getvalue()


def run_experiment(spark, system, dataset):

    load_dataset(spark, system, dataset)

    df = spark.sql(QUERY)


    initial_plan = get_formatted_plan(df)


    rows = df.collect()


    final_plan = get_formatted_plan(df)


    executed_plan = (
        df._jdf.queryExecution()
        .executedPlan()
        .toString()
    )

    prefix = f"{system}_{dataset}_Q2"

    (OUT / f"{prefix}_initial.txt").write_text(
        initial_plan,
        encoding="utf-8"
    )

    (OUT / f"{prefix}_final.txt").write_text(
        final_plan,
        encoding="utf-8"
    )

    (OUT / f"{prefix}_executed.txt").write_text(
        executed_plan,
        encoding="utf-8"
    )


    final_section = executed_plan.split(
        "== Initial Plan =="
    )[0]

    finalized = "isFinalPlan=true" in executed_plan

    sort_merge = "SortMergeJoin" in final_section

    broadcast = "BroadcastHashJoin" in final_section

    skew_join = bool(
        re.search(
            r"isSkew\s*=\s*true|"
            r"SortMergeJoin[^\n]*\bskew\s*=\s*true|"
            r"AQEShuffleRead[^\n]*\bskewed\b",
            final_section,
            flags=re.IGNORECASE
        )
    )

    print("----------------------------------------")
    print(f"Finalized: {finalized}")
    print(f"Sort Merge Join: {sort_merge}")
    print(f"Broadcast Hash Join: {broadcast}")
    print(f"Skew Join Detected: {skew_join}")
    print(f"Output rows: {len(rows)}")
    print("----------------------------------------")

    return {
        "system": system,
        "dataset": dataset,
        "query": "Q2",
        "aqe": "on",
        "finalized": finalized,
        "sort_merge_join": sort_merge,
        "broadcast_hash_join": broadcast,
        "skew_join_detected": skew_join,
        "output_rows": len(rows)
    }


def main():

    builder = (
        SparkSession.builder
        .appName("Controlled-Skew-Join-Experiment")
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

    for key, value in CONFIG.items():
        builder = builder.config(key, value)

    spark = configure_spark_with_delta_pip(
        builder
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    results = []

    try:

        print("\nControlled Spark configuration:")

        for key in CONFIG:
            print(f"{key} = {spark.conf.get(key)}")

        (OUT / "experiment_config.txt").write_text(
            "\n".join(
                f"{key} = {spark.conf.get(key)}"
                for key in CONFIG
            ),
            encoding="utf-8"
        )

        for system in ["spark_csv", "spark_delta"]:

            for dataset in ["balanced", "skewed"]:

                result = run_experiment(
                    spark,
                    system,
                    dataset
                )

                results.append(result)

        summary_file = OUT / "skew_join_summary.csv"

        with summary_file.open(
            "w",
            newline="",
            encoding="utf-8"
        ) as f:

            writer = csv.DictWriter(
                f,
                fieldnames=list(results[0].keys())
            )

            writer.writeheader()
            writer.writerows(results)

        print("\n========================================")
        print("Controlled skew join experiment completed!")
        print(f"Configurations completed: {len(results)}")
        print(f"Results saved to: {OUT}")
        print("========================================")

        for result in results:

            print(
                f"{result['system']} | "
                f"{result['dataset']} | "
                f"Skew Join: "
                f"{result['skew_join_detected']}"
            )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
