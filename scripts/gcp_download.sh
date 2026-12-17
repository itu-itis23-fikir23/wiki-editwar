#!/usr/bin/env bash
# Aylık MediaWiki History dosyalarını hızlı aynadan (umu.se) indirip Cloud Storage'a koyar. Cloud Shell'de çalıştırılır.
# dumps.wikimedia.org GCP'den ~0,2 MB/sn veriyor, ayna 20-130 MB/sn. Her dosya /tmp'ye iner, bucket'a kopyalanır, silinir.
# Kullanım:
#   BUCKET=gs://wiki-editwar-100574367688 bash scripts/gcp_download.sh 2021-12 2026-11   # başlangıç ve bitiş ayı (dahil)
# Önce dosya adlarını kontrol etmek için:  curl -s $MIRROR/ | grep -o '2026-11.enwiki.[0-9-]*.tsv.bz2' | sort -u | head
set -eo pipefail
B=${BUCKET:?BUCKET=gs://... verin}
SNAP=${SNAP:-2026-11}
MIRROR=${MIRROR:-https://ftp.acc.umu.se/mirror/wikimedia.org/other/mediawiki_history/$SNAP/enwiki}
DEST=${DEST:-$B/data/snap$SNAP/raw}
FROM=${1:?başlangıç ayı, ör. 2021-12}; TO=${2:?bitiş ayı, ör. 2026-11}
m=$FROM
while :; do
  f=$SNAP.enwiki.$m.tsv.bz2
  want=$(curl -sI "$MIRROR/$f" | awk 'tolower($1)=="content-length:"{print $2+0}')
  have=$(gcloud storage ls -l "$DEST/$f" 2>/dev/null | awk 'NR==1{print $1+0}') || true
  if [ -z "$want" ] || [ "$want" = 0 ]; then echo "!!! $f aynada yok, atlandı"
  elif [ "$have" = "$want" ]; then echo "    $f zaten var ($want bayt)"
  else
    echo "=== $(date +%H:%M:%S) $f ($((want/1048576)) MB)"
    curl -s --fail -o /tmp/$f "$MIRROR/$f"
    gcloud storage cp -q /tmp/$f "$DEST/$f" && rm -f /tmp/$f
  fi
  [ "$m" = "$TO" ] && break
  m=$(date -d "$m-01 +1 month" +%Y-%m)
done
echo "=== BITTI: $(gcloud storage ls "$DEST/" | wc -l) dosya, $(gcloud storage du -s "$DEST" | awk '{printf "%.1f GB", $1/1e9}')"
