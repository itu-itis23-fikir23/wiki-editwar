#!/usr/bin/env bash
# Kavga tanımı v2 gerçek zamanlı akış demosu (Kafka, Docker).
# Ağu-Eyl ısınma (durum kurulur), Eki-Kas skorlanır. Model sadece Ekim öncesiyle eğitilir.
# Kullanım: bash scripts/stream_v2_demo.sh [hız=10000]   (FROM/TO/SCORE_FROM ile aralık değiştirilebilir)
set -eo pipefail
RATE=${1:-10000}
FROM=${FROM:-2026-08-01}; TO=${TO:-2026-11-30}; SCORE_FROM=${SCORE_FROM:-2026-10-01}  # tekrar oynatılacak aralık
export PYTHONPATH=src DATA_DIR=${DATA_DIR:-runs/1y} RESULTS_DIR=${RESULTS_DIR:-runs/1y/results} LOCAL=1 DRIVER_MEM=${DRIVER_MEM:-8g}
MODEL=$DATA_DIR/models/esc_gbt
LOG=$DATA_DIR/logs; mkdir -p $LOG
if [ ! -d "$MODEL" ]; then
  echo "=== tırmanma modeli eğitiliyor (< 2026-10-01)"
  python src/13_escalation.py --save-model $MODEL --train-until 2026-10-01 --skip-eval 2>&1 | grep -E "tetik|kaydedildi"
fi
TOPIC=reverts_v2_${RATE}_$(date +%H%M%S)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic $TOPIC --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
echo "=== dinleyici başlıyor (topic=$TOPIC)"
python src/06b_stream_v2.py --source kafka --topic $TOPIC --model $MODEL --score-from $SCORE_FROM --idle-stop 40 \
  > $LOG/stream_v2_$RATE.log 2>&1 &
LP=$!
sleep 60
echo "=== üretici: $RATE olay/sn"
python src/05b_producer_v2.py --from $FROM --to $TO --rate $RATE --topic $TOPIC 2>&1 | tail -2
wait $LP
grep -v "WARN\|^Setting\|^To adjust\|^  batch " $LOG/stream_v2_$RATE.log | tail -25
