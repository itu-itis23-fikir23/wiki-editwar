#!/usr/bin/env bash
# Simüle kümede (veya gerçek kümede) executor sayısına göre süre ölçümü.
# Her executor = 2 çekirdek (bir worker'ın tamamı). Sonuçlar results/benchmarks.csv'ye
# MODE_LABEL=cluster-sim-<N>exec etiketiyle eklenir.
#
#   bash scripts/cluster_bench.sh              # 1,2,3 executor, 1 tekrar
#   EXECS="1 3" REPS=3 bash scripts/cluster_bench.sh
#   SKIP_PARQUET=1 bash scripts/cluster_bench.sh   # Parquet dönüşümünü ölçme (uzun sürer)
set -eo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="${PYTHONPATH:-src}" DATA_DIR="${DATA_DIR:-data}" SIZE_LABEL="${SIZE_LABEL:-3month}"
export SHUFFLE_PARTS="${SHUFFLE_PARTS:-32}" DRIVER_MEM="${DRIVER_MEM:-4g}"
: "${SPARK_MASTER:?SPARK_MASTER ayarlı değil (ör. spark://spark-master:7077)}"
unset LOCAL CORES
EXECS="${EXECS:-1 2 3}"; REPS="${REPS:-1}"; EXEC_CORES="${EXEC_CORES:-2}"; EXEC_MEM="${EXEC_MEM:-5g}"
quiet() { grep -v -E "WARN|setLogLevel|default log level|Shutdown hooks|^\s+at |StacklessClosed|Failed to send RPC|removed our application|Exiting due to error" || true; }

for rep in $(seq "$REPS"); do
  for n in $EXECS; do
    export SPARK_CONF="spark.cores.max=$((n*EXEC_CORES));spark.executor.cores=$EXEC_CORES;spark.executor.memory=$EXEC_MEM"
    export MODE_LABEL="cluster-sim-${n}exec"
    echo "===== tekrar $rep | $n executor ($((n*EXEC_CORES)) çekirdek) ====="
    if [ -z "$SKIP_PARQUET" ]; then python src/01_to_parquet.py 2>&1 | quiet; fi
    python src/03_reverts.py 2>&1 | quiet
    python src/03_reverts.py --bucketed 2>&1 | quiet
  done
done
echo; echo "Bitti. Sonuçlar: results/benchmarks.csv (mode=cluster-sim-*)"
