import duckdb, os
BASE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(BASE, "data", "yuqi")
DST = os.path.join(BASE, "data", "parquet")
os.makedirs(DST, exist_ok=True)
con = duckdb.connect()
for name in ["balanced_orders", "skewed_orders", "balanced_lineitem", "skewed_lineitem"]:
    src = os.path.join(SRC, f"{name}.csv")
    dst = os.path.join(DST, f"{name}.parquet")
    con.execute(f"COPY (SELECT * FROM read_csv('{src}', header=true)) TO '{dst}' (FORMAT PARQUET)")
    n = con.execute(f"SELECT COUNT(*) FROM '{dst}'").fetchone()[0]
    print(name, n, "rows ->", dst, os.path.getsize(dst), "bytes")
print("CSV sizes:")
for f in sorted(os.listdir(SRC)):
    if f.endswith(".csv"):
        print(f, os.path.getsize(os.path.join(SRC, f)), "bytes")
print("Parquet sizes:")
for f in sorted(os.listdir(DST)):
    print(f, os.path.getsize(os.path.join(DST, f)), "bytes")
