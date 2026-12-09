#!/usr/bin/env bash


set -euo pipefail
DATASET="${1:?usage: load_and_time.sh balanced|skewed [dbname]}"
DB="${2:-lakehouse_benchmark}"
BASE="$(cd "$(dirname "$0")/../.." && pwd)"
mkdir -p "$BASE/results"

psql -d "$DB" -f "$BASE/sql/postgres/schema.sql"
{
  echo "dataset=$DATASET db=$DB"
  /usr/bin/time -p psql -d "$DB" -v ON_ERROR_STOP=1 -c "\copy customers FROM '$BASE/data/$DATASET/customers.csv' CSV HEADER"
  /usr/bin/time -p psql -d "$DB" -v ON_ERROR_STOP=1 -c "\copy orders FROM '$BASE/data/$DATASET/orders.csv' CSV HEADER"
} > "$BASE/results/postgres_load_$DATASET.txt" 2>&1
psql -d "$DB" -Atc "SELECT pg_size_pretty(pg_database_size(current_database()));" \
  > "$BASE/results/postgres_size_$DATASET.txt"
echo "Done — see results/postgres_load_$DATASET.txt and results/postgres_size_$DATASET.txt"
