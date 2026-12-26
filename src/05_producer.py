"""Revert olaylarını zaman sırasıyla Kafka'ya (ya da test için bir klasöre) hızlandırılmış basar.

Kullanım:
  # Kafka'ya, saniyede 1000 olay:
  python src/05_producer.py --rate 1000
  # Sadece ilk 50 bin olay, 10000 olay/sn:
  python src/05_producer.py --rate 10000 --limit 50000
  # Kafka olmadan test (JSON dosyaları yazar; 06_stream_alerts.py --source dir ile okunur):
  python src/05_producer.py --to-dir data/stream_in --limit 20000

Her mesaj: key=page_id (aynı sayfa aynı partition'a düşer), value=JSON
  {page_id, revert_ts, reverter, reverted, reverting_rev, ingest_ms}
ingest_ms = mesajın üretildiği an (gecikme ölçümü için).
Not: bu 'canlı veri' DEĞİL, tarihsel verinin yeniden akıtılmasıdır (stream replay).
"""
import argparse
import json
import os
import time

import pandas as pd

import common as C


def load(limit):
    p = C.path("parquet", "reverts")
    df = pd.read_parquet(p, columns=["page_id", "revert_ts", "reverter", "reverted", "reverting_rev",
                                     "reverter_is_bot", "reverted_is_bot"])
    df = df[~df.reverter_is_bot & ~df.reverted_is_bot]
    df = df.sort_values("revert_ts")
    if limit:
        df = df.head(limit)
    df["revert_ts"] = df["revert_ts"].dt.strftime("%Y-%m-%d %H:%M:%S")
    return df[["page_id", "revert_ts", "reverter", "reverted", "reverting_rev"]].to_dict("records")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=int, default=1000, help="saniyede olay sayısı")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--topic", default="reverts")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--to-dir", default=None, help="Kafka yerine bu klasöre JSON satırları yaz")
    ap.add_argument("--chunk", type=int, default=5000, help="--to-dir için dosya başına olay")
    a = ap.parse_args()

    events = load(a.limit)
    print(f"{len(events)} olay yüklendi, hedef hız {a.rate}/sn")

    if a.to_dir:
        os.makedirs(a.to_dir, exist_ok=True)
        now = int(time.time() * 1000)
        for i in range(0, len(events), a.chunk):
            with open(os.path.join(a.to_dir, f"part-{i // a.chunk:05d}.json"), "w") as f:
                for e in events[i:i + a.chunk]:
                    e = dict(e, page_id=int(e["page_id"]), ingest_ms=now)
                    f.write(json.dumps(e) + "\n")
        print("klasöre yazıldı:", a.to_dir)
        return

    from kafka import KafkaProducer

    prod = KafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=20, batch_size=262144,
                         acks=1, compression_type="gzip")
    t0 = time.time()
    sent = 0
    step = max(1, a.rate // 20)  # 50 ms'lik dilimler
    while sent < len(events):
        batch = events[sent:sent + step]
        now = int(time.time() * 1000)
        for e in batch:
            e = dict(e, page_id=int(e["page_id"]), ingest_ms=now)
            prod.send(a.topic, key=str(e["page_id"]).encode(), value=json.dumps(e).encode())
        sent += len(batch)
        target = t0 + sent / a.rate
        delay = target - time.time()
        if delay > 0:
            time.sleep(delay)
        if sent % (a.rate * 5) < step:
            print(f"gönderilen: {sent}  ({sent / (time.time() - t0):.0f}/sn)")
    prod.flush()
    dur = time.time() - t0
    print(f"bitti: {sent} olay, {dur:.1f} sn, ortalama {sent / dur:.0f}/sn")


if __name__ == "__main__":
    main()
