"""Kavga tanımı v2 akışı için revert olaylarını Kafka'ya (ya da klasöre) zaman sırasıyla basar.

05_producer.py'den farkı: mesajlar zenginleştirilmiş revert tablosundan (04a) gelir ve 06b'nin
vandalizm filtresi ile tırmanma modeli için gereken alanları da taşır (etiket, özet, kullanıcı
deneyimi, hesap yaşı, geri alma hızı ...). Bot revert'leri gönderilmez.

Kullanım:
  python src/05b_producer_v2.py --from 2026-08-01 --to 2026-11-30 --rate 10000 --topic reverts_v2
  python src/05b_producer_v2.py --from 2026-08-01 --to 2026-11-30 --to-dir runs/1y/stream_in_v2   # Kafka'sız test
Her mesaj: key=page_id, value=JSON (alanlar: FIELDS + ingest_ms). Bu canlı veri değil, tarihsel
verinin yeniden akıtılmasıdır (stream replay).
"""
import argparse
import json
import math
import os
import time

import pandas as pd

import common as C

FIELDS = ["page_id", "page_title", "revert_ts", "reverting_rev", "reverter", "reverted", "secs_to_revert",
          "rr_temp", "rd_temp", "rr_revcount", "rd_revcount", "rr_age_days", "rd_age_days",
          "rr_groups", "rr_tags", "rr_comment", "rd_bytes_diff"]


def load(date_from, date_to, limit):
    df = pd.read_parquet(C.path("parquet", "reverts_enriched"),
                         columns=FIELDS + ["reverter_is_bot", "reverted_is_bot"])
    df = df[~df.reverter_is_bot & ~df.reverted_is_bot].drop(columns=["reverter_is_bot", "reverted_is_bot"])
    if date_from:
        df = df[df.revert_ts >= pd.Timestamp(date_from)]
    if date_to:
        df = df[df.revert_ts < pd.Timestamp(date_to) + pd.Timedelta(days=1)]
    df = df.drop_duplicates(["reverting_rev", "reverted"]).sort_values(["revert_ts", "reverting_rev"])
    if limit:
        df = df.head(limit)
    df["revert_ts"] = df.revert_ts.dt.strftime("%Y-%m-%d %H:%M:%S")
    recs = df[FIELDS].to_dict("records")
    for r in recs:  # NaN -> None (JSON null)
        for k, v in r.items():
            if isinstance(v, float) and math.isnan(v):
                r[k] = None
        r["page_id"] = int(r["page_id"])
        r["reverting_rev"] = int(r["reverting_rev"])
    return recs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="date_from", default=None)
    ap.add_argument("--to", dest="date_to", default=None)
    ap.add_argument("--rate", type=int, default=10000, help="saniyede olay")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--topic", default="reverts_v2")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--to-dir", default=None)
    ap.add_argument("--chunk", type=int, default=20000)
    a = ap.parse_args()

    ev = load(a.date_from, a.date_to, a.limit)
    print(f"{len(ev)} olay yüklendi ({ev[0]['revert_ts'] if ev else '-'} .. {ev[-1]['revert_ts'] if ev else '-'}), "
          f"hedef hız {a.rate}/sn")
    if a.to_dir:
        os.makedirs(a.to_dir, exist_ok=True)
        now = int(time.time() * 1000)
        for i in range(0, len(ev), a.chunk):
            with open(os.path.join(a.to_dir, f"part-{i // a.chunk:05d}.json"), "w") as f:
                for e in ev[i:i + a.chunk]:
                    f.write(json.dumps(dict(e, ingest_ms=now)) + "\n")
        print("klasöre yazıldı:", a.to_dir)
        return

    from kafka import KafkaProducer
    prod = KafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=20, batch_size=262144, acks=1,
                         compression_type="gzip")
    t0, sent, step = time.time(), 0, max(1, a.rate // 20)
    while sent < len(ev):
        now = int(time.time() * 1000)
        for e in ev[sent:sent + step]:
            prod.send(a.topic, key=str(e["page_id"]).encode(), value=json.dumps(dict(e, ingest_ms=now)).encode())
        sent += min(step, len(ev) - sent)
        d = t0 + sent / a.rate - time.time()
        if d > 0:
            time.sleep(d)
        if sent % (a.rate * 10) < step:
            print(f"  {sent}/{len(ev)} gönderildi ({sent / (time.time() - t0):.0f}/sn)", flush=True)
    prod.flush()
    print(f"bitti: {sent} olay, {time.time() - t0:.1f} sn, ortalama {sent / (time.time() - t0):.0f}/sn")


if __name__ == "__main__":
    main()
