import streamlit as st


POSTGRES = {
    "Balanced": {"Q1": 5.20, "Q2": 22.68, "Q3": 18.66, "Q4": 7.83},
    "Skewed": {"Q1": 5.14, "Q2": 23.59, "Q3": 17.21, "Q4": 9.40},
}
DUCKDB_CSV = {
    "Balanced": {"Q1": 0.27, "Q2": 4.57, "Q3": 3.59, "Q4": 1.62},
    "Skewed": {"Q1": 0.25, "Q2": 4.68, "Q3": 4.68, "Q4": 1.68},
}
DUCKDB_PARQUET = {
    "Balanced": {"Q1": 0.30, "Q2": 4.85, "Q3": 4.06, "Q4": 1.46},
    "Skewed": {"Q1": 0.36, "Q2": 4.83, "Q3": 4.87, "Q4": 1.66},
}
SPARK_OFF = {
    "Balanced": {"Q1": 161.81, "Q2": 631.60, "Q3": 552.96, "Q4": 298.63},
    "Skewed": {"Q1": 111.33, "Q2": 670.87, "Q3": 488.28, "Q4": 155.93},
}
SPARK_ON = {
    "Balanced": {"Q1": 171.45, "Q2": 496.37, "Q3": 466.79, "Q4": 202.71},
    "Skewed": {"Q1": 111.98, "Q2": 516.77, "Q3": 362.83, "Q4": 172.48},
}
SPARK_DELTA_OFF = {
    "Balanced": {"Q1": 147.23, "Q2": 484.97, "Q3": 372.12, "Q4": 208.40},
    "Skewed": {"Q1": 110.20, "Q2": 467.95, "Q3": 498.10, "Q4": 171.84},
}
SPARK_DELTA_ON = {
    "Balanced": {"Q1": 124.53, "Q2": 461.61, "Q3": 297.17, "Q4": 185.79},
    "Skewed": {"Q1": 109.28, "Q2": 328.58, "Q3": 279.89, "Q4": 189.11},
}

QUERIES = {
    "Q1": ("Aggregation",
           "SELECT COUNT(*), SUM(l_extendedprice) FROM lineitem;"),
    "Q2": ("Join + group by customer, top 10",
           "SELECT o_custkey, SUM(l_extendedprice) AS total\n"
           "FROM orders JOIN lineitem ON o_orderkey = l_orderkey\n"
           "GROUP BY o_custkey ORDER BY total DESC LIMIT 10;"),
    "Q3": ("Group by the skewed key, top 10",
           "SELECT l_orderkey, COUNT(*) AS cnt FROM lineitem\n"
           "GROUP BY l_orderkey ORDER BY cnt DESC LIMIT 10;"),
    "Q4": ("Filter + join + aggregation",
           "SELECT COUNT(*), SUM(l_extendedprice)\n"
           "FROM orders JOIN lineitem ON o_orderkey = l_orderkey\n"
           "WHERE o_orderdate >= '2024-06-01';"),
}

st.set_page_config(page_title="Lakehouse vs Warehouse Demo",
                   layout="centered")
st.title("Lakehouse vs Warehouse under Skewed Data")
st.write("COSC-5606 Group 16 - Yuqi Xiao, Sahil Kumar, Rohit Bhatti")
st.write("Change any option below and the result updates at once. "
         "All times are real medians of 3 runs (ms).")


st.header("What does skew look like?")
st.write(
    "Both datasets have the same 20,000 orders and 100,000 lineitems. "
    "The difference is only how the lineitems are spread over the orders:"
)
st.write(
    "- **Balanced:** every order has exactly **5** lineitems. "
    "No order is special.\n"
    "- **Skewed:** 1% of the orders (keys 1-200) hold **40%** of all "
    "lineitems. The biggest order has **200** lineitems."
)
st.write(
    "So in Q3 (group by order key), the top key has 5 lineitems on the "
    "balanced data and 200 on the skewed data - the same query, but one "
    "group is 40 times bigger. That is what skew looks like."
)
st.bar_chart(
    {"Balanced (top order key)": [5], "Skewed (top order key)": [200]},
)
st.caption("Lineitems in the biggest group (Q3 top key): 5 vs 200.")


st.header("Run a query")

dataset = st.selectbox("Dataset", ["Balanced", "Skewed"])
system = st.selectbox("System", ["PostgreSQL", "DuckDB", "Spark"])
query = st.selectbox("Query", ["Q1", "Q2", "Q3", "Q4"],
                     format_func=lambda q: f"{q} - {QUERIES[q][0]}")

duck_source = None
spark_aqe = None
spark_source = None
if system == "DuckDB":
    duck_source = st.radio("DuckDB reads from", ["CSV", "Parquet"],
                           horizontal=True)
if system == "Spark":
    spark_source = st.radio("Spark reads from", ["CSV", "Delta"],
                            horizontal=True)
    spark_aqe = st.radio("Spark Adaptive Query Execution (AQE)",
                         ["OFF", "ON"], horizontal=True)


if system == "PostgreSQL":
    time_ms = POSTGRES[dataset][query]
    detail = "PostgreSQL 19.0, database lakehouse_yuqi"
elif system == "DuckDB":
    table = DUCKDB_PARQUET if duck_source == "Parquet" else DUCKDB_CSV
    time_ms = table[dataset][query]
    detail = f"DuckDB 1.4.5 on {duck_source} files"
else:
    if spark_source == "Delta":
        table = SPARK_DELTA_ON if spark_aqe == "ON" else SPARK_DELTA_OFF
        detail = f"Spark 3.5.7 + Delta Lake 3.3.2, AQE {spark_aqe}"
    else:
        table = SPARK_ON if spark_aqe == "ON" else SPARK_OFF
        detail = f"Spark 3.5.7, CSV, AQE {spark_aqe}"
    time_ms = table[dataset][query]


st.success(f"**{query} on {system} ({dataset}): {time_ms} ms**  — {detail}")
st.code(QUERIES[query][1], language="sql")


compare_fast = {
    "PostgreSQL": POSTGRES[dataset][query],
    "DuckDB (CSV)": DUCKDB_CSV[dataset][query],
    "DuckDB (Parquet)": DUCKDB_PARQUET[dataset][query],
}
compare_spark = {
    "Spark CSV AQE OFF": SPARK_OFF[dataset][query],
    "Spark CSV AQE ON": SPARK_ON[dataset][query],
    "Spark Delta AQE OFF": SPARK_DELTA_OFF[dataset][query],
    "Spark Delta AQE ON": SPARK_DELTA_ON[dataset][query],
}
st.write(f"Fast systems, {query} on {dataset} data (ms):")
st.bar_chart(compare_fast)
st.write(f"Spark, {query} on {dataset} data (ms):")
st.bar_chart(compare_spark)


st.header("All results (ms, medians of 3 runs)")
st.write("PostgreSQL")
st.table(POSTGRES)
st.write("DuckDB - CSV")
st.table(DUCKDB_CSV)
st.write("DuckDB - Parquet")
st.table(DUCKDB_PARQUET)
st.write("Spark CSV - AQE OFF")
st.table(SPARK_OFF)
st.write("Spark CSV - AQE ON")
st.table(SPARK_ON)
st.write("Spark Delta - AQE OFF")
st.table(SPARK_DELTA_OFF)
st.write("Spark Delta - AQE ON")
st.table(SPARK_DELTA_ON)

st.header("Findings")
st.write(
    "- DuckDB is the fastest on every query (about 0.3-5 ms), because it "
    "reads columnar data straight from the file.\n"
    "- PostgreSQL is steady (about 5-24 ms); skew barely moves it - "
    "Q4 is 20% slower, Q3 is 8% faster.\n"
    "- Spark is the slowest, but AQE cuts Q2/Q3 by 16-26% on CSV "
    "(up to 44% on Delta skewed Q3) - except Q1, which is slower "
    "with AQE on.\n"
    "- Delta beats CSV on Spark on most cells (up to 36% faster on Q2 "
    "skewed with AQE on).\n"
    "- Skew hits Q3 hardest in DuckDB Parquet (+20%), because one group "
    "becomes 40 times bigger."
)
