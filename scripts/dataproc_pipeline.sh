#!/usr/bin/env bash
# Pipeline'ın tamamı GCP Dataproc'ta (master düğümünde çalıştırılır). Varsayılan 1 yıl; LEVEL ve RAW_GLOB ile başka veri.
# Veri ve ara çıktılar Cloud Storage'da (DATA_DIR=gs://...), doğrulama dosyaları da oraya kopyalanır.
# Kullanım (master'da, repo kökünde):
#   BUCKET=gs://wiki-editwar-100574367688 EXECS=4 bash scripts/dataproc_pipeline.sh
#   STEPS="01_to_parquet 03_reverts 03_reverts_b" EXECS=1 REPS=3 TAG=scale bash scripts/dataproc_pipeline.sh   # ölçekleme
#   LEVEL=5y STEPS="01_to_parquet 03_reverts 03_reverts_b" bash scripts/dataproc_pipeline.sh
#   (03_reverts_b = bucketed, shuffle'sız self-join; süreler results_gcp/benchmarks.csv'de MODE=dataproc-<N>exec)
set -eo pipefail
B=${BUCKET:?BUCKET=gs://... verin}
N=${EXECS:-4}
TAG=${TAG:-full}
STEPS=${STEPS:-"01_to_parquet 02_sanity 03_reverts 04_editwar 01b_revert_meta 04a_enrich_reverts 04b_editwar_v2 08b_onset 08b_onset7 08b_all 13_escalation"}
L=${LEVEL:-1y}
export PYTHONPATH=src SIZE_LABEL=$L MODE_LABEL=dataproc-${N}exec
export DATA_DIR=$B/runs/$L RAW_GLOB="${RAW_GLOB:-$B/data/snap2026-11/raw/*.tsv.bz2}" RESULTS_DIR=results_gcp SHUFFLE_PARTS=${SHUFFLE_PARTS:-64}
export SPARK_CONF="spark.dynamicAllocation.enabled=false;spark.executor.instances=$N;spark.executor.cores=2;spark.executor.memory=${EXEC_MEM:-5g}"
LOG=logs_gcp/${L}_${TAG}_${N}exec; mkdir -p $LOG results_gcp
gcloud storage cp reference/an3_reports.csv reference/block_log.csv $B/reference/ >/dev/null 2>&1 || true
SUB="spark-submit --master yarn --driver-memory ${DRIVER_MEM:-10g}"
REPS=${REPS:-1}
echo "=== $(date +%H:%M:%S) başlıyor: $N executor x 2 çekirdek | DATA_DIR=$DATA_DIR | adımlar: $STEPS" | tee $LOG/summary.txt
for rep in $(seq $REPS); do
[ "$REPS" -gt 1 ] && echo "##### tekrar $rep/$REPS" | tee -a $LOG/summary.txt
for s in $STEPS; do
  case $s in
    03_reverts_b) cmd="$SUB src/03_reverts.py --bucketed" ;;
    08b_onset)  cmd="$SUB src/08b_ml_eval.py --mode onset --folds 4 --test-days 30" ;;
    08b_onset7) cmd="$SUB src/08b_ml_eval.py --mode onset --calm-days 7 --folds 4 --test-days 30" ;;
    08b_all)    cmd="$SUB src/08b_ml_eval.py --mode all --folds 4 --test-days 30" ;;
    04b_editwar_v2) cmd="$SUB src/04b_editwar_v2.py --an3 $B/reference/an3_reports.csv --blocks $B/reference/block_log.csv --as-default" ;;
    *) cmd="$SUB src/$s.py" ;;
  esac
  t0=$(date +%s)
  echo "=== $(date +%H:%M:%S) $s" | tee -a $LOG/summary.txt
  $cmd > $LOG/${s}_r$rep.log 2>&1 || { echo "!!! $s HATA verdi, son satırlar:" | tee -a $LOG/summary.txt; grep -v WARN $LOG/${s}_r$rep.log | tail -15 | tee -a $LOG/summary.txt; exit 1; }
  t1=$(date +%s)
  echo "    süre: $((t1 - t0)) sn" | tee -a $LOG/summary.txt
  grep -E "^\[bench\]|yazılan revizyon|toplam revizyon|revert sayısı|conflict page-days|3RR ihlali|edit war epizotu|recall|tetik|havuzlanmış|^(logreg|random_forest|gbt)[a-z_+]* +0\.|^random_forest\+user" $LOG/${s}_r$rep.log | grep -v WARN | head -14 | sed 's/^/    /' | tee -a $LOG/summary.txt || true
done
done
echo "=== $(date +%H:%M:%S) BITTI" | tee -a $LOG/summary.txt
gcloud storage cp -r $LOG results_gcp $B/results/ >/dev/null 2>&1 && echo "loglar ve sonuçlar bucket'a kopyalandı: $B/results/"
