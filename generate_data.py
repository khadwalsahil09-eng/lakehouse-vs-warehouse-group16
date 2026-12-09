from pathlib import Path
import numpy as np
import pandas as pd


BASE = Path(__file__).resolve().parent
CSV_DIR = BASE / "data" / "yuqi"
PARQUET_DIR = BASE / "data" / "parquet"

CSV_DIR.mkdir(parents=True, exist_ok=True)
PARQUET_DIR.mkdir(parents=True, exist_ok=True)

NUM_ORDERS = 20000
NUM_LINEITEMS = 100000
SEED = 42

rng = np.random.default_rng(SEED)


orders = pd.DataFrame({
    "o_orderkey": np.arange(1, NUM_ORDERS + 1),
    "o_custkey": rng.integers(1, 5001, NUM_ORDERS),
    "o_totalprice": np.round(
        rng.uniform(100, 10000, NUM_ORDERS), 2
    ),
    "o_orderdate": (
        pd.Timestamp("2024-01-01")
        + pd.to_timedelta(
            rng.integers(0, 365, NUM_ORDERS),
            unit="D"
        )
    )
})


balanced_keys = np.repeat(
    orders["o_orderkey"].to_numpy(),
    NUM_LINEITEMS // NUM_ORDERS
)


hot_count = int(NUM_ORDERS * 0.01)
hot_rows = int(NUM_LINEITEMS * 0.40)

hot_keys = np.arange(1, hot_count + 1)
normal_keys = np.arange(hot_count + 1, NUM_ORDERS + 1)

hot_distribution = np.full(
    hot_count,
    hot_rows // hot_count
)

hot_distribution[:hot_rows % hot_count] += 1

normal_rows = NUM_LINEITEMS - hot_rows

normal_distribution = np.full(
    len(normal_keys),
    normal_rows // len(normal_keys)
)

normal_distribution[
    :normal_rows % len(normal_keys)
] += 1

skewed_keys = np.concatenate([
    np.repeat(hot_keys, hot_distribution),
    np.repeat(normal_keys, normal_distribution)
])

rng.shuffle(skewed_keys)


quantities = rng.integers(
    1, 51, NUM_LINEITEMS
)

prices = np.round(
    rng.uniform(10, 1000, NUM_LINEITEMS),
    2
)

def create_lineitems(keys):
    df = pd.DataFrame({
        "l_orderkey": keys,
        "l_quantity": quantities,
        "l_extendedprice": prices
    })

    df["l_linenumber"] = (
        df.groupby("l_orderkey").cumcount() + 1
    )

    return df[
        [
            "l_orderkey",
            "l_linenumber",
            "l_quantity",
            "l_extendedprice"
        ]
    ]


balanced = create_lineitems(balanced_keys)
skewed = create_lineitems(skewed_keys)


def validate_dataset(name, df):
    assert len(df) == NUM_LINEITEMS

    assert df["l_orderkey"].isin(
        orders["o_orderkey"]
    ).all()

    assert not df.duplicated(
        ["l_orderkey", "l_linenumber"]
    ).any()

    assert not df.isnull().any().any()

    counts = df["l_orderkey"].value_counts()

    hot_percentage = (
        df["l_orderkey"].isin(hot_keys).mean() * 100
    )

    print(f"\n{name} Dataset")
    print(f"Total rows: {len(df)}")
    print(f"Unique order keys: {len(counts)}")
    print(f"Maximum rows per key: {counts.max()}")
    print(f"Minimum rows per key: {counts.min()}")
    print(f"Hot key percentage: {hot_percentage:.2f}%")

    return hot_percentage


balanced_pct = validate_dataset(
    "Balanced", balanced
)

skewed_pct = validate_dataset(
    "Skewed", skewed
)

assert np.isclose(balanced_pct, 1.0)
assert np.isclose(skewed_pct, 40.0)


datasets = {
    "balanced": balanced,
    "skewed": skewed
}

for name, lineitems in datasets.items():


    orders.to_csv(
        CSV_DIR / f"{name}_orders.csv",
        index=False
    )

    lineitems.to_csv(
        CSV_DIR / f"{name}_lineitem.csv",
        index=False
    )


    orders.to_parquet(
        PARQUET_DIR / f"{name}_orders.parquet",
        index=False
    )

    lineitems.to_parquet(
        PARQUET_DIR / f"{name}_lineitem.parquet",
        index=False
    )

print("\nAll datasets generated successfully!")
print(f"CSV files: {CSV_DIR}")
print(f"Parquet files: {PARQUET_DIR}")
