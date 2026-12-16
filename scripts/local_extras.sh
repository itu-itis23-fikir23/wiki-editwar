#!/usr/bin/env bash
# Proposal'daki tek makine ölçümleri (WSL, repo kökünden):
#   1) Spark local[1,2,4,8,16] ölçeklemesi: 3 aylık TSV->Parquet (1 kez) ve 1 yıllık revert join (REPS kez)
#   2) TSV.bz2 ile Parquet: aynı sorgu iki formatta (1 yıl, REPS kez)
#   3) Kafka gecikmesi saniyede 100 ve 1.000 olayda (Docker Desktop açık olmalı; 10.000 zaten ölçüldü)
# Kullanım: bash scripts/local_extras.sh            # hepsi
#           PART="1 2" bash scripts/local_extras.sh  # sadece 1 ve 2
set -eo pipefail
export PYTHONPATH=src DRIVER_MEM=${DRIVER_MEM:-24g} RESULTS_DIR=runs/1y/results
unset LOCAL
REPS=${REPS:-3}; PART=${PART:-"1 2 3"}
LOG=runs/1y/logs/extras; mkdir -p $LOG
q() { grep -E "^\[bench\]|revert sayısı|tekrar|aynı mı|disk:|yazılan revizyon|gönderildi|^bitti|işlenen olay|ESC:|WAR:" | grep -v WARN || true; }
if [[ " $PART " == *" 1 "* ]]; then
  echo "##### 1) Spark local[n] ölçeklemesi $(date +%H:%M)"
  for c in 1 2 4 8 16; do
    echo "== $c çekirdek | 3 aylık TSV -> Parquet"
    CORES=$c DATA_DIR=runs/3m SIZE_LABEL=3m MODE_LABEL=local-${c}core python src/01_to_parquet.py 2>&1 | tee $LOG/parq3m_c$c.log | q
    for r in $(seq $REPS); do
      echo "== $c çekirdek | 1 yıllık revert join | tekrar $r"
      CORES=$c DATA_DIR=runs/1y SIZE_LABEL=1y MODE_LABEL=local-${c}core python src/03_reverts.py 2>&1 | tee $LOG/join1y_c${c}_r$r.log | q
    done
  done
fi
if [[ " $PART " == *" 2 "* ]]; then
  echo "##### 2) TSV.bz2 ile Parquet $(date +%H:%M)"
  CORES=16 DATA_DIR=runs/1y SIZE_LABEL=1y MODE_LABEL=local-16core python src/14_format_bench.py --reps $REPS 2>&1 | tee $LOG/format.log | q
fi
if [[ " $PART " == *" 3 "* ]]; then
  echo "##### 3) Kafka gecikmesi, 100 ve 1.000 olay/sn $(date +%H:%M)"
  docker compose up -d >/dev/null 2>&1; sleep 15
  FROM=2026-11-01 TO=2026-11-03 SCORE_FROM=2026-11-01 bash scripts/stream_v2_demo.sh 100 2>&1 | tee $LOG/kafka_100.log | q
  FROM=2026-11-01 TO=2026-11-30 SCORE_FROM=2026-11-01 bash scripts/stream_v2_demo.sh 1000 2>&1 | tee $LOG/kafka_1000.log | q
  docker compose stop >/dev/null 2>&1
fi
echo "##### BITTI $(date +%H:%M)"
grep -E "local-|query_" runs/1y/results/benchmarks.csv runs/3m/results/benchmarks.csv 2>/dev/null | tail -60
