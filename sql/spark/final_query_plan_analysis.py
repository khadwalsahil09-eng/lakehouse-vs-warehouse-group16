import os
import io
from pathlib import Path
from contextlib import redirect_stdout


os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

from spark_benchmark_yuqi import QUERIES, load_dataset


BASE = Path(__file__).resolve().parents[2]

DELTA = BASE / "data" / "delta"

OUT = BASE / "results" / "final_query_plans"

OUT.mkdir(parents=True, exist_ok=True)


def load_delta_dataset(spark, dataset):

    for table in ["orders", "lineitem"]:

        path = DELTA / dataset / table

        if not (path / "_delta_log").exists():
            raise FileNotFoundError(
                f"Missing Delta table: {path}"
            )

        df = spark.read.format("delta").load(str(path))

        df.createOrReplaceTempView(table)

    print(f"Loaded Delta dataset: {dataset}")


def capture_plan(spark, system, dataset, aqe, query, sql):

    spark.conf.set(
        "spark.sql.adaptive.enabled",
        "true" if aqe == "on" else "false"
    )


    df = spark.sql(sql)


    initial_buffer = io.StringIO()

    with redirect_stdout(initial_buffer):
        df.explain(mode="formatted")

    initial_plan = initial_buffer.getvalue()


    result = df.collect()


    final_buffer = io.StringIO()

    with redirect_stdout(final_buffer):
        df.explain(mode="formatted")

    final_plan = final_buffer.getvalue()


    folder = OUT / system

    folder.mkdir(parents=True, exist_ok=True)

    prefix = f"{dataset}_{aqe}_{query}"

    initial_file = folder / f"{prefix}_initial.txt"
    final_file = folder / f"{prefix}_final.txt"

    initial_file.write_text(
        initial_plan,
        encoding="utf-8"
    )

    final_file.write_text(
        final_plan,
        encoding="utf-8"
    )


    if aqe == "on":
        finalized = "isFinalPlan=true" in final_plan
        status = "YES" if finalized else "NO"
    else:
        status = "N/A (AQE OFF)"

    print(
        f"{system} | {dataset} | "
        f"AQE={aqe} | {query} | "
        f"Finalized: {status} | "
        f"Output rows: {len(result)}"
    )


def main():

    builder = (
        SparkSession.builder
        .appName("Final-Query-Plan-Analysis")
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

    completed = 0

    try:

        for system in ["spark_csv", "spark_delta"]:

            for dataset in ["balanced", "skewed"]:

                spark.catalog.clearCache()

                if system == "spark_csv":
                    load_dataset(spark, dataset)
                else:
                    load_delta_dataset(spark, dataset)

                for aqe in ["off", "on"]:

                    for query, sql in QUERIES.items():

                        capture_plan(
                            spark,
                            system,
                            dataset,
                            aqe,
                            query,
                            sql
                        )

                        completed += 1

        print("\n========================================")
        print("Query plan analysis completed!")
        print(f"Configurations completed: {completed}")
        print(f"Plans saved to: {OUT}")
        print("========================================")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
