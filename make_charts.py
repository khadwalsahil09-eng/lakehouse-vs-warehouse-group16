from pathlib import Path
import pandas as pd
import numpy as np
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


BASE = Path(__file__).resolve().parent
RESULTS = BASE / "results"
OUT = RESULTS / "charts"

OUT.mkdir(parents=True, exist_ok=True)

QUERIES = ["Q1", "Q2", "Q3", "Q4"]
DATASETS = ["balanced", "skewed"]

PG_FILE = RESULTS / "postgres_results.csv"
DUCK_CSV_FILE = RESULTS / "duckdb_csv_results.csv"
DUCK_PARQUET_FILE = RESULTS / "duckdb_parquet_results.csv"
SPARK_FILE = RESULTS / "spark_results.csv"
DELTA_FILE = RESULTS / "delta_results.csv"


def load_results(filepath, has_aqe=False):

    if not filepath.exists():
        raise FileNotFoundError(
            f"Missing result file: {filepath}"
        )

    df = pd.read_csv(filepath)

    required = {"dataset", "query"}

    if has_aqe:
        required.add("aqe")

    if not required.issubset(df.columns):
        raise ValueError(
            f"{filepath.name} is missing required columns."
        )

    df["dataset"] = (
        df["dataset"].astype(str).str.strip().str.lower()
    )

    df["query"] = (
        df["query"].astype(str).str.strip().str.upper()
        .str.extract(r"^(Q[1-4])(?:_|$)", expand=False)
    )

    if df["query"].isna().any():
        raise ValueError(
            f"Invalid query names in {filepath.name}"
        )

    if not df["dataset"].isin(DATASETS).all():
        raise ValueError(
            f"Invalid dataset names in {filepath.name}"
        )

    group_columns = ["dataset", "query"]

    if has_aqe:

        df["aqe"] = (
            df["aqe"].astype(str).str.strip().str.lower()
            .replace({
                "true": "on",
                "false": "off",
                "1": "on",
                "0": "off"
            })
        )

        if not df["aqe"].isin(["on", "off"]).all():
            raise ValueError(
                f"Invalid AQE values in {filepath.name}"
            )

        group_columns.append("aqe")


    if "median_ms" in df.columns:

        df["median_ms"] = pd.to_numeric(
            df["median_ms"], errors="raise"
        )

        if df.duplicated(group_columns).any():
            raise ValueError(
                f"Duplicate benchmark groups: {filepath.name}"
            )


    elif "time_ms" in df.columns:

        df["time_ms"] = pd.to_numeric(
            df["time_ms"], errors="raise"
        )

        if not np.isfinite(df["time_ms"]).all():
            raise ValueError("Invalid individual run times.")

        if (df["time_ms"] <= 0).any():
            raise ValueError("Run times must be positive.")

        df = (
            df.groupby(group_columns, as_index=False)["time_ms"]
            .median()
            .rename(columns={"time_ms": "median_ms"})
        )

    else:
        raise ValueError(
            f"{filepath.name} needs median_ms or time_ms."
        )

    if not np.isfinite(df["median_ms"]).all():
        raise ValueError("Query times must be finite.")

    if (df["median_ms"] <= 0).any():
        raise ValueError("Query times must be positive.")

    expected = 16 if has_aqe else 8

    if len(df) != expected:
        raise ValueError(
            f"{filepath.name}: expected {expected} groups, "
            f"found {len(df)}"
        )

    print(f"Loaded: {filepath.name} ({len(df)} groups)")

    return df


def get_times(df, dataset, aqe=None):

    selected = df[df["dataset"] == dataset]

    if aqe is not None:
        selected = selected[selected["aqe"] == aqe]

    values = selected.set_index("query")["median_ms"]

    missing = [q for q in QUERIES if q not in values.index]

    if missing:
        raise ValueError(
            f"Missing results: {dataset}, AQE={aqe}, {missing}"
        )

    return [float(values[q]) for q in QUERIES]


def grouped_bar(title, ylabel, series, filename, log=False):

    x = np.arange(len(QUERIES))
    width = 0.82 / len(series)

    fig, ax = plt.subplots(figsize=(12, 6.5))

    for i, (label, values) in enumerate(series):

        positions = (
            x + (i - (len(series) - 1) / 2) * width
        )

        ax.bar(
            positions,
            values,
            width,
            label=label
        )

    ax.set_xticks(x)
    ax.set_xticklabels(QUERIES)
    ax.set_xlabel("Query")
    ax.set_ylabel(ylabel)
    ax.set_title(title, fontsize=14, fontweight="bold")

    if log:
        ax.set_yscale("log")

    ax.legend(
        loc="upper center",
        bbox_to_anchor=(0.5, -0.13),
        ncol=min(3, len(series)),
        fontsize=9
    )

    ax.grid(axis="y", alpha=0.25)
    ax.set_axisbelow(True)

    fig.tight_layout()

    fig.savefig(
        OUT / filename,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    print(f"Saved: {OUT / filename}")


pg = load_results(PG_FILE)

duck_csv = load_results(DUCK_CSV_FILE)

duck_parquet = load_results(DUCK_PARQUET_FILE)

spark = load_results(SPARK_FILE, has_aqe=True)

delta = load_results(DELTA_FILE, has_aqe=True)

pg_bal = get_times(pg, "balanced")
pg_skw = get_times(pg, "skewed")

duck_csv_bal = get_times(duck_csv, "balanced")
duck_csv_skw = get_times(duck_csv, "skewed")

duck_parquet_bal = get_times(duck_parquet, "balanced")
duck_parquet_skw = get_times(duck_parquet, "skewed")

spark_bal_off = get_times(spark, "balanced", "off")
spark_bal_on = get_times(spark, "balanced", "on")
spark_skw_off = get_times(spark, "skewed", "off")
spark_skw_on = get_times(spark, "skewed", "on")

delta_bal_off = get_times(delta, "balanced", "off")
delta_bal_on = get_times(delta, "balanced", "on")
delta_skw_off = get_times(delta, "skewed", "off")
delta_skw_on = get_times(delta, "skewed", "on")


grouped_bar(
    "Query Time by System - Balanced Dataset",
    "Median execution time (ms, log scale)",
    [
        ("PostgreSQL", pg_bal),
        ("DuckDB CSV", duck_csv_bal),
        ("DuckDB Parquet", duck_parquet_bal),
        ("Spark CSV AQE OFF", spark_bal_off),
        ("Spark CSV AQE ON", spark_bal_on),
        ("Spark Delta AQE OFF", delta_bal_off),
        ("Spark Delta AQE ON", delta_bal_on)
    ],
    "chart1_balanced_by_system.png",
    log=True
)


grouped_bar(
    "Query Time by System - Skewed Dataset",
    "Median execution time (ms, log scale)",
    [
        ("PostgreSQL", pg_skw),
        ("DuckDB CSV", duck_csv_skw),
        ("DuckDB Parquet", duck_parquet_skw),
        ("Spark CSV AQE OFF", spark_skw_off),
        ("Spark CSV AQE ON", spark_skw_on),
        ("Spark Delta AQE OFF", delta_skw_off),
        ("Spark Delta AQE ON", delta_skw_on)
    ],
    "chart2_skewed_by_system.png",
    log=True
)


grouped_bar(
    "Spark CSV - AQE Performance Comparison",
    "Median execution time (ms)",
    [
        ("Balanced AQE OFF", spark_bal_off),
        ("Balanced AQE ON", spark_bal_on),
        ("Skewed AQE OFF", spark_skw_off),
        ("Skewed AQE ON", spark_skw_on)
    ],
    "chart3_spark_aqe.png"
)


def skew_effect(balanced, skewed):

    balanced = np.array(balanced)
    skewed = np.array(skewed)

    return (skewed - balanced) / balanced * 100


grouped_bar(
    "Data Skew Effect Across All Systems",
    "Execution time change (%)",
    [
        ("PostgreSQL",
         skew_effect(pg_bal, pg_skw)),

        ("DuckDB CSV",
         skew_effect(duck_csv_bal, duck_csv_skw)),

        ("DuckDB Parquet",
         skew_effect(duck_parquet_bal, duck_parquet_skw)),

        ("Spark CSV AQE OFF",
         skew_effect(spark_bal_off, spark_skw_off)),

        ("Spark CSV AQE ON",
         skew_effect(spark_bal_on, spark_skw_on)),

        ("Spark Delta AQE OFF",
         skew_effect(delta_bal_off, delta_skw_off)),

        ("Spark Delta AQE ON",
         skew_effect(delta_bal_on, delta_skw_on))
    ],
    "chart4_skew_effect.png"
)


grouped_bar(
    "Spark Delta Lake - AQE Performance Comparison",
    "Median execution time (ms)",
    [
        ("Balanced AQE OFF", delta_bal_off),
        ("Balanced AQE ON", delta_bal_on),
        ("Skewed AQE OFF", delta_skw_off),
        ("Skewed AQE ON", delta_skw_on)
    ],
    "chart5_delta_aqe.png"
)


fig, axes = plt.subplots(
    2, 2,
    figsize=(13, 9),
    sharey=True
)

comparisons = [
    (
        "Balanced - AQE OFF",
        spark_bal_off,
        delta_bal_off
    ),
    (
        "Balanced - AQE ON",
        spark_bal_on,
        delta_bal_on
    ),
    (
        "Skewed - AQE OFF",
        spark_skw_off,
        delta_skw_off
    ),
    (
        "Skewed - AQE ON",
        spark_skw_on,
        delta_skw_on
    )
]

x = np.arange(len(QUERIES))
width = 0.35

for ax, (title, csv_times, delta_times) in zip(
    axes.flat, comparisons
):

    ax.bar(
        x - width / 2,
        csv_times,
        width,
        label="Spark CSV"
    )

    ax.bar(
        x + width / 2,
        delta_times,
        width,
        label="Spark Delta Lake"
    )

    ax.set_xticks(x)
    ax.set_xticklabels(QUERIES)
    ax.set_title(title)
    ax.set_ylabel("Median execution time (ms)")
    ax.grid(axis="y", alpha=0.25)
    ax.set_axisbelow(True)
    ax.legend()

fig.suptitle(
    "Spark CSV vs Spark Delta Lake",
    fontsize=16,
    fontweight="bold"
)

fig.tight_layout(rect=[0, 0, 1, 0.95])

fig.savefig(
    OUT / "chart6_spark_csv_vs_delta.png",
    dpi=300,
    bbox_inches="tight"
)

plt.close(fig)

print(
    f"Saved: {OUT / 'chart6_spark_csv_vs_delta.png'}"
)


combined = []

configurations = [
    ("PostgreSQL", pg),
    ("DuckDB CSV", duck_csv),
    ("DuckDB Parquet", duck_parquet),
    ("Spark CSV", spark),
    ("Spark Delta Lake", delta)
]

for system_name, df in configurations:

    temp = df.copy()
    temp["system"] = system_name

    if "aqe" not in temp.columns:
        temp["aqe"] = "N/A"

    combined.append(
        temp[
            [
                "system",
                "dataset",
                "aqe",
                "query",
                "median_ms"
            ]
        ]
    )

summary = pd.concat(combined, ignore_index=True)

summary.to_csv(
    RESULTS / "all_benchmark_results.csv",
    index=False
)

print("\n========================================")
print("All six charts generated successfully!")
print(f"Total benchmark groups: {len(summary)}")
print("Combined results: all_benchmark_results.csv")
print("========================================")
