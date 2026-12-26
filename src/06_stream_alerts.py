"""Spark Structured Streaming ile 3RR ve edit-war alarmları.

Kullanım:
  # Kafka'dan (docker compose up -d kafka ve topic oluşturulmuş olmalı):
  LOCAL=1 python src/06_stream_alerts.py --source kafka --duration 120
  # Kafka olmadan test (05_producer.py --to-dir ile üretilen klasör):
  LOCAL=1 python src/06_stream_alerts.py --source dir --input data/stream_in --once

Alarmlar (olay zamanına göre, 24 saatlik pencere, 1 saat kaydırma):
  * 3RR   : aynı kullanıcı aynı sayfada pencerede >3 geri alma işlemi (farklı reverting_rev)
  * WAR   : aynı sayfada pencerede, iki kullanıcı birbirini iki yönde de geri almış (>=1 çift)
Not: kayan pencere yüzünden aynı patlama birden fazla pencerede alarm üretir; raporda
(sayfa, kullanıcı) bazında tekilleştirin.

Ölçülenler: throughput (işlenen satır/sn) ve alarm gecikmesi (alarmın yazıldığı an - ilgili
mesajların Kafka'ya girdiği an). results/stream_metrics.csv içine yazılır.
"""
import argparse
import csv
import os
import time

from pyspark.sql import functions as F
from pyspark.sql import types as T

import common as C

SCHEMA = T.StructType([
    T.StructField("page_id", T.LongType()),
    T.StructField("revert_ts", T.StringType()),
    T.StructField("reverter", T.StringType()),
    T.StructField("reverted", T.StringType()),
    T.StructField("reverting_rev", T.LongType()),
    T.StructField("ingest_ms", T.LongType()),
])


def write_alerts(batch_df, batch_id, name="q"):
    out = C.path("stream_out", "alerts", name)  # her sorgu kendi klasorune yazar (yaris durumunu onler)
    now_ms = int(time.time() * 1000)
    (batch_df.withColumn("latency_ms", F.lit(now_ms) - F.col("max_ingest_ms"))
             .withColumn("batch_id", F.lit(batch_id))
             .write.mode("append").parquet(out))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "dir"], default="kafka")
    ap.add_argument("--input", default="data/stream_in")
    ap.add_argument("--topic", default="reverts")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--duration", type=int, default=120, help="Kafka modunda çalışma süresi (sn)")
    ap.add_argument("--once", action="store_true", help="dir modunda mevcut dosyaları işle ve bitir")
    ap.add_argument("--trigger", default="5 seconds")
    a = ap.parse_args()

    pkgs = [C.kafka_package()] if a.source == "kafka" else None
    spark = C.get_spark("06_stream_alerts", extra_packages=pkgs)

    if a.source == "kafka":
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", a.bootstrap)
               .option("subscribe", a.topic)
               .option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", os.environ.get("MAX_OFFSETS", "200000"))
               .load())
        ev = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
    else:
        ev = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 4).json(a.input)

    ev = ev.withColumn("ts", F.to_timestamp("revert_ts"))
    ev = ev.withColumn("u1", F.least("reverter", "reverted")).withColumn("u2", F.greatest("reverter", "reverted"))
    ev = ev.withWatermark("ts", "1 day")
    win = F.window("ts", "24 hours", "1 hour")

    # 3RR: mesaj = geri alınan revizyon; sayılan şey geri alma işlemi -> farklı reverting_rev sayısı
    # (streaming'de countDistinct yok; collect_set'in boyu aynı işi görür)
    rr3 = (ev.groupBy(win, "page_id", "reverter")
             .agg(F.size(F.collect_set("reverting_rev")).alias("n"), F.max("ingest_ms").alias("max_ingest_ms"))
             .filter("n > 3")
             .select(F.lit("3RR").alias("type"), F.col("window.start").alias("win_start"),
                     "page_id", F.col("reverter").alias("who"), "n", "max_ingest_ms"))
    # WAR: pencere içinde aynı çiftin iki yönde de reverti -> directions=2
    # (streaming'de countDistinct desteklenmez; iki yönü iki bayrakla izliyoruz)
    pair = (ev.groupBy(win, "page_id", "u1", "u2")
              .agg(F.max(F.when(F.col("reverter") == F.col("u1"), 1).otherwise(0)).alias("d1"),
                   F.max(F.when(F.col("reverter") == F.col("u2"), 1).otherwise(0)).alias("d2"),
                   F.count("*").alias("n"), F.max("ingest_ms").alias("max_ingest_ms"))
              .filter("d1 = 1 AND d2 = 1")
              .select(F.lit("WAR").alias("type"), F.col("window.start").alias("win_start"),
                      "page_id", F.concat_ws("<->", "u1", "u2").alias("who"), "n", "max_ingest_ms"))

    trig = {"availableNow": True} if (a.source == "dir" and a.once) else {"processingTime": a.trigger}
    cp = C.path("stream_out", "_checkpoints")
    queries = []
    for name, df in (("rr3", rr3), ("war", pair)):
        q = (df.writeStream.outputMode("update").foreachBatch(lambda d, i, n=name: write_alerts(d, i, n))
               .option("checkpointLocation", f"{cp}/{name}").queryName(name).trigger(**trig).start())
        queries.append(q)

    t0 = time.time()
    if "availableNow" in trig:
        for q in queries:
            q.awaitTermination()
    else:
        time.sleep(a.duration)
        for q in queries:
            q.stop()
    wall = time.time() - t0

    # --- metrikler ---
    rows = []
    for q in queries:
        prog = [p for p in q.recentProgress if p.get("numInputRows", 0) > 0]
        if not prog:
            continue
        inp = sum(p["numInputRows"] for p in prog)
        dur = sum(p["durationMs"].get("triggerExecution", 0) for p in prog) / 1000.0
        rows.append((q.name, inp, round(inp / dur, 1) if dur else 0))
    out = spark.read.parquet(C.path("stream_out", "alerts", "*"))
    print("\nalarm sayıları:")
    out.groupBy("type").agg(F.count("*").alias("n_alerts"),
                            F.countDistinct("page_id").alias("pages"),
                            F.round(F.avg("latency_ms")).alias("avg_latency_ms"),
                            F.max("latency_ms").alias("max_latency_ms")).show()
    print("işleme hızı (satır/sn, sorgu başına):", rows)
    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    with open(os.path.join(C.RESULTS_DIR, "stream_metrics.csv"), "a", newline="") as f:
        w = csv.writer(f)
        for r in rows:
            w.writerow([time.strftime("%Y-%m-%d %H:%M:%S"), a.source, r[0], r[1], r[2], round(wall, 1)])


if __name__ == "__main__":
    main()
