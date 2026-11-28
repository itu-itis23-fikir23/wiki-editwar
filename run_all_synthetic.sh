#!/usr/bin/env bash
# Sentetik veriyle tüm hattı uçtan uca dener (Kafka hariç). İlk kez buradan başlayın.
set -e
export PYTHONPATH=src LOCAL=1 DRIVER_MEM=${DRIVER_MEM:-3g} SHUFFLE_PARTS=8
python src/make_synthetic.py
COLS_FILE=data/cols_synthetic.txt python src/01_to_parquet.py
python src/02_sanity.py
python src/03_reverts.py
python src/04_editwar.py
python src/05_producer.py --to-dir data/stream_in --limit 20000
python src/06_stream_alerts.py --source dir --input data/stream_in --once
python src/07_graph.py --engine networkx
python src/08_ml.py --mode all --k 20 50
python src/08_ml.py --mode onset --k 20 50
python src/10_plot.py
echo "TAMAM. results/ klasörüne bakın."
