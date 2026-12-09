set -euo pipefail


DATASET="${1:-balanced}"
DB="${PGDATABASE:-lakehouse_yuqi}"

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DATA_DIR="$BASE/data/yuqi"
RESULTS_DIR="$BASE/results"
SCHEMA="$BASE/sql/postgres/schema_yuqi.sql"

mkdir -p "$RESULTS_DIR"


if [[ "$DATASET" != "balanced" && "$DATASET" != "skewed" ]]; then
    echo "Error: Dataset must be balanced or skewed."
    exit 1
fi


if ! command -v psql >/dev/null 2>&1; then
    echo "Error: psql is not installed or not on PATH."
    exit 1
fi

if command -v python3 >/dev/null 2>&1; then
    PYTHON=python3
elif command -v python >/dev/null 2>&1; then
    PYTHON=python
else
    echo "Error: Python 3 is required."
    exit 1
fi


for TABLE in orders lineitem; do
    FILE="$DATA_DIR/${DATASET}_${TABLE}.csv"

    if [[ ! -f "$FILE" ]]; then
        echo "Error: Missing file: $FILE"
        exit 1
    fi
done

if [[ ! -f "$SCHEMA" ]]; then
    echo "Error: Missing schema: $SCHEMA"
    exit 1
fi

echo "=================================="
echo "PostgreSQL Load Benchmark"
echo "Dataset: $DATASET"
echo "Database: $DB"
echo "=================================="


echo "Creating database tables..."

psql -X -v ON_ERROR_STOP=1 \
    -d "$DB" \
    -f "$SCHEMA"


measure_load() {
    local TABLE="$1"
    local FILE="$DATA_DIR/${DATASET}_${TABLE}.csv"

    local START
    local END

    START=$("$PYTHON" -c \
        "import time; print(time.perf_counter_ns())")


    psql -X -v ON_ERROR_STOP=1 \
        -d "$DB" \
        -c "\copy $TABLE FROM '$FILE' WITH (FORMAT csv, HEADER true)" >&2

    END=$("$PYTHON" -c \
        "import time; print(time.perf_counter_ns())")

    "$PYTHON" -c \
        "print(round(($END - $START) / 1000000, 3))"
}

echo "Loading orders..."
ORDERS_MS=$(measure_load orders)

echo "Loading lineitem..."
LINEITEM_MS=$(measure_load lineitem)

TOTAL_MS=$("$PYTHON" -c \
    "print(round($ORDERS_MS + $LINEITEM_MS, 3))")


echo "Checking row counts..."

ORDERS_COUNT=$(psql -X -v ON_ERROR_STOP=1 \
    -d "$DB" -Atc \
    "SELECT COUNT(*) FROM orders;")

LINEITEM_COUNT=$(psql -X -v ON_ERROR_STOP=1 \
    -d "$DB" -Atc \
    "SELECT COUNT(*) FROM lineitem;")

if [[ "$ORDERS_COUNT" -ne 20000 ]]; then
    echo "Error: Expected 20000 orders, got $ORDERS_COUNT"
    exit 1
fi

if [[ "$LINEITEM_COUNT" -ne 100000 ]]; then
    echo "Error: Expected 100000 lineitems, got $LINEITEM_COUNT"
    exit 1
fi


SIZE_BYTES=$(psql -X -v ON_ERROR_STOP=1 \
    -d "$DB" -Atc "
    SELECT
        pg_total_relation_size('orders') +
        pg_total_relation_size('lineitem');
    ")


OUT="$RESULTS_DIR/postgres_load_${DATASET}.csv"

echo "dataset,orders_count,lineitem_count,orders_load_ms,lineitem_load_ms,total_load_ms,storage_bytes" > "$OUT"

echo "$DATASET,$ORDERS_COUNT,$LINEITEM_COUNT,$ORDERS_MS,$LINEITEM_MS,$TOTAL_MS,$SIZE_BYTES" >> "$OUT"

echo ""
echo "=================================="
echo "PostgreSQL Load Completed"
echo "=================================="
echo "Dataset: $DATASET"
echo "Orders: $ORDERS_COUNT"
echo "Lineitems: $LINEITEM_COUNT"
echo "Orders load: $ORDERS_MS ms"
echo "Lineitem load: $LINEITEM_MS ms"
echo "Total load: $TOTAL_MS ms"
echo "Storage: $SIZE_BYTES bytes"
echo "Results saved to: $OUT"
