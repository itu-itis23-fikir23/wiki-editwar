#!/usr/bin/env bash
# Kafka yük testi: 100 / 1000 / 10000 olay/sn (3 aylık revert verisi)
export LOCAL=1 PYTHONPATH=src DRIVER_MEM=3g SHUFFLE_PARTS=32 CORES=2
mkdir -p results/stream
for cfg in "100 6000" "1000 60000" "10000 300000"; do
  rate=${cfg% *}; limit=${cfg#* }; topic=reverts_${rate}_$(date +%H%M%S)
  echo "=== hiz=$rate olay/sn, $limit olay, topic=$topic ==="
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic $topic --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
  rm -rf data/stream_out
  python src/06_stream_alerts.py --source kafka --topic $topic --duration 200 > results/stream/listener_$rate.log 2>&1 &
  LP=$!
  sleep 75
  python src/05_producer.py --rate $rate --limit $limit --topic $topic 2>&1 | tee results/stream/producer_$rate.log | tail -3
  wait $LP
  grep -v "WARN\|^Setting\|^To adjust" results/stream/listener_$rate.log | tail -25
done
echo "BITTI"
