#!/usr/bin/env bash
# Kullanım: bash scripts/run_level.sh 3m "2026-01 2026-02 2026-03"
set -eo pipefail
L=$1; MONTHS=$2
R=runs/$L
mkdir -p $R/raw $R/results $R/logs
for m in $MONTHS; do ln -sf ../../snap2026-11/raw_all/2026-11.enwiki.$m.tsv.bz2 $R/raw/; done
ls -lL $R/raw
export PYTHONPATH=src DATA_DIR=$R RESULTS_DIR=$R/results SIZE_LABEL=$L LOCAL=1 DRIVER_MEM=${DRIVER_MEM:-24g}
for s in 01_to_parquet 02_sanity 03_reverts 04_editwar; do
  echo "=== $s $(date +%H:%M:%S)"
  python src/$s.py 2>&1 | tee $R/logs/$s.log
done
echo "=== 09_pandas $(date +%H:%M:%S)"
python src/09_pandas_baseline.py 2>&1 | tee $R/logs/09_pandas.log
echo "=== BITTI $(date +%H:%M:%S)"
du -sh $R/parquet
