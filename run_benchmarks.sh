#!/usr/bin/env bash
# Tek makinede ölçekleme deneyi: Pandas vs Spark 1/2/4/tüm çekirdek.
# Kullanım: SIZE_LABEL=1month ./run_benchmarks.sh   (önce 01_to_parquet çalışmış olmalı)
set -e
export PYTHONPATH=src
SIZE_LABEL=${SIZE_LABEL:-1month}; export SIZE_LABEL
python src/09_pandas_baseline.py
for c in 1 2 4 "*"; do
  export CORES="$c" MODE_LABEL="spark-local[$c]"
  python src/03_reverts.py
done
unset CORES MODE_LABEL
python src/10_plot.py
