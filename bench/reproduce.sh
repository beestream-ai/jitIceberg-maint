#!/usr/bin/env bash
# Reproduces the AWS results on TPC-DS store_sales, end to end, with the code and versions those runs used.
#
#   reproduce.sh <data dir> [scale factor] [all|data|gpu|spark|summary]      (defaults: 100, all)
#
#   data     DuckDB dsdgen -> store_sales Parquet -> three partitioned Iceberg tables, each with the same 2% of
#            tickets deleted: ss_pos (v2 position deletes), ss_dv (v3 deletion vectors), ss_eq (v3, one
#            equality-delete file a partition, as a CDC writer leaves)
#   gpu      jitmaint's engine (TpcdsBench): sorted compaction of the three tables, equality deletes -> deletion
#            vectors on ss_eq (GPU and the CPU twin); every run checked against the table's answer, then rolled back
#   spark    Spark with Iceberg's own procedures on the same tables (rewrite_data_files sort, and bin-pack with
#            deletes applied, Spark's way to drop equality deletes); checked and rolled back the same way
#   summary  the README's table from the CSVs (bench/summarize.py)
#
# Results go to <data dir>/results-sf<N>/*.csv. RUNS (default 3) warm runs follow one discarded run.
# For the comparison at similar price, run "data" and "spark" on the CPU instance as well and summarise with
# python3 bench/summarize.py <GPU results> --spark-dir <CPU results> --cpu-price 2.218 (see bench/README.md).
#
# Needs, all in the jitmaint-bench image (docker/Dockerfile.bench): jitmaint on the PATH, TORNADOVM_HOME, JAVA_HOME
# (JDK 21), libcudf on LD_LIBRARY_PATH, SPARK_HOME, ICEBERG_SPARK_JAR, python3 with duckdb.
set -euo pipefail
if [ "${1:-}" = "--help" ] || [ $# -lt 1 ]; then sed -n '2,23p' "$0" | sed 's/^# \{0,1\}//'; exit 0; fi
HERE="$(cd "$(dirname "$0")" && pwd)"
DATA="$(mkdir -p "$1" && cd "$1" && pwd)"
SF="${2:-100}"
WHAT="${3:-all}"
RUNS="${RUNS:-3}"
SRC="$DATA/tpcds-src/sf$SF"
WH="$DATA/tpcds-sf$SF/ss"           # the Hadoop warehouse's namespace directory
OUT="$DATA/results-sf$SF"
SPARK_SCRIPTS="${SPARK_SCRIPTS:-$HERE/spark}"
[ -d "$SPARK_SCRIPTS" ] || SPARK_SCRIPTS="$HERE/../engine/tornadovm"
mkdir -p "$OUT"
step() { echo "[$(date +%H:%M:%S)] $*"; }

spark() {   # spark <script> <args...>: Spark local[all cores] with Iceberg's runtime and a Hadoop catalog
  "$SPARK_HOME/bin/spark-submit" --master "local[${THREADS:-$(nproc)}]" --driver-memory "${SPARK_MEMORY:-40g}" \
    --jars "$ICEBERG_SPARK_JAR" \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.local.type=hadoop \
    --conf spark.sql.catalog.local.warehouse="$(dirname "$WH")" \
    --conf spark.sql.catalog.local.cache-enabled=false \
    --conf spark.ui.enabled=false \
    "$SPARK_SCRIPTS/$1" "${@:2}"
}

engine_cp() {   # the engine's classes, as the jitmaint launcher puts them on the class path
  local lib; lib="$(dirname "$(dirname "$(readlink -f "$(command -v jitmaint)")")")/lib"
  echo "$lib/*:$(ls "$TORNADOVM_HOME"/share/java/tornado/tornado-{api,cudf}-*.jar 2>/dev/null | tr '\n' ':')"
}

data() {
  if [ ! -f "$SRC/store_sales/store_sales.parquet" ]; then
    step "data: dsdgen sf=$SF (DuckDB; SF100 takes 1-3 hours)"
    python3 "$HERE/gen_tpcds.py" "$SF" "$SRC"
  fi
  step "data: ss_pos, ss_dv, ss_eq (Spark)"
  spark tpcds_partitioned_setup.py "$WH" "$SRC/store_sales" 2>&1 | grep -v WARN
  step "data: ss_eq's equality deletes, one file a partition"
  "$JAVA_HOME/bin/java" -Xmx"${SPARK_MEMORY:-40g}" --enable-preview -cp "$(engine_cp)" \
    org.apache.iceberg.tornadovm.bench.AddPartitionedEqualityDeletes "$WH/ss_eq" ss_ticket_number "$WH/_eq_keys"
}

gpu() {
  jitmaint qualify --table-path "$WH/ss_eq"
  export LIBCUDF_HOST_DECOMPRESSION="${LIBCUDF_HOST_DECOMPRESSION:-HYBRID}"   # as in the AWS runs
  step "gpu: sorted compaction"
  JITMAINT_MAIN=org.apache.iceberg.tornadovm.bench.TpcdsBench jitmaint "$WH" sorted "$RUNS" ss_pos ss_dv ss_eq \
    | tee "$OUT/gpu-sorted.csv"
  step "gpu: equality deletes -> deletion vectors (GPU, then the CPU twin)"
  JITMAINT_MAIN=org.apache.iceberg.tornadovm.bench.TpcdsBench jitmaint "$WH" convert "$RUNS" ss_eq \
    | tee "$OUT/gpu-convert.csv"
}

spark_runs() {
  step "spark: sorted compaction"
  spark tpcds_partitioned_bench.py "$WH" sorted "$RUNS" ss_pos ss_dv ss_eq | tee "$OUT/spark-sorted.csv"
  step "spark: rewrite with deletes applied (removes the equality deletes)"
  spark tpcds_partitioned_bench.py "$WH" rewrite "$RUNS" ss_eq | tee "$OUT/spark-rewrite.csv"
}

case "$WHAT" in
  data) data ;;
  gpu) gpu ;;
  spark) spark_runs ;;
  summary) ;;
  all) data; gpu; spark_runs ;;
  *) echo "unknown step: $WHAT (all|data|gpu|spark|summary)"; exit 2 ;;
esac
step "summary (Spark on this instance; prices: GPU_PRICE/CPU_PRICE USD/h)"
python3 "$HERE/summarize.py" "$OUT" --gpu-price "${GPU_PRICE:-3.187}" ${CPU_PRICE:+--cpu-price "$CPU_PRICE"} \
  | tee "$OUT/summary.md"
