"""TSV.bz2 ile Parquet karşılaştırması: aynı sorgu, iki format (proposal: "TSV vs. Parquet").

Sorgu: makale (ns0) revizyonlarının aylık sayısı ve bunlardan kaçının geri alındığı.
  * TSV.bz2 : ham dump dosyaları (78 sütun, metin) okunur, ayrıştırılır, filtrelenir
  * Parquet : 01_to_parquet.py'nin yazdığı tablo (28 sütun, sütun bazlı, ym'e göre bölümlü);
              sadece gereken sütunlar okunur
İki sonuç birebir aynı olmalı. Ayrıca iki formatın diskteki boyutu yazılır.

Kullanım:  LOCAL=1 DATA_DIR=runs/1y python src/14_format_bench.py [--reps 3]
"""
import argparse
import glob
import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

import common as C

COLS_FILE = os.environ.get("COLS_FILE", "src/cols.txt")
RAW_GLOB = os.environ.get("RAW_GLOB", C.path("raw", "*.tsv.bz2"))


def tsv_query(spark, cols):
    schema = T.StructType([T.StructField(c, T.StringType()) for c in cols])
    df = (spark.read.option("sep", "\t").option("header", "false").option("quote", "\u0000")
          .option("escape", "\u0000").option("nullValue", "").schema(schema).csv(RAW_GLOB))
    ns = os.environ.get("NAMESPACES", "0")
    df = df.filter((F.col("event_entity") == "revision") & (F.col("event_type") == "create"))
    if ns != "all" and "page_namespace" in df.columns:
        df = df.filter(F.col("page_namespace").isin(ns.split(",")))
    return (df.withColumn("ym", F.date_format(F.to_timestamp("event_timestamp"), "yyyy-MM"))
            .groupBy("ym").agg(F.count("*").alias("n"),
                               F.sum((F.col("revision_is_identity_reverted") == "true").cast("long")).alias("reverted"))
            .orderBy("ym").collect())


def parquet_query(spark):
    df = spark.read.parquet(C.path("parquet", "revisions"))
    return (df.groupBy("ym").agg(F.count("*").alias("n"),
                                 F.sum(F.col("revision_is_identity_reverted").cast("long")).alias("reverted"))
            .orderBy("ym").collect())


def du(pattern_or_dir):
    if os.path.isdir(pattern_or_dir):
        return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(pattern_or_dir) for f in fs)
    return sum(os.path.getsize(os.path.realpath(p)) for p in glob.glob(pattern_or_dir))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    a = ap.parse_args()
    cols = [l.strip() for l in open(COLS_FILE) if l.strip()]
    spark = C.get_spark("14_format_bench")
    mode = os.environ.get("MODE_LABEL", "spark-local")
    size = os.environ.get("SIZE_LABEL", "current")
    res = {}
    for rep in range(1, a.reps + 1):
        for fmt in ("tsv_bz2", "parquet"):
            with C.Timer() as t:
                r = tsv_query(spark, cols) if fmt == "tsv_bz2" else parquet_query(spark)
            res[fmt] = [(x.ym, x.n, x.reverted) for x in r]
            print(f"  tekrar {rep} | {fmt:8s}: {t.seconds:7.1f} sn | toplam revizyon {sum(x[1] for x in res[fmt])}")
            C.log_bench(f"query_{fmt}", mode, size, t.seconds, f"rep={rep}")
    print("iki formatın sonucu aynı mı:", res["tsv_bz2"] == res["parquet"])
    if res["tsv_bz2"] != res["parquet"]:
        for x, y in zip(res["tsv_bz2"], res["parquet"]):
            if x != y:
                print("   fark:", x, y)
    if not C._is_uri(C.DATA_DIR):
        b, p = du(RAW_GLOB), du(C.path("parquet", "revisions"))
        print(f"disk: TSV.bz2 {b / 1e9:.2f} GB | Parquet (revisions) {p / 1e9:.2f} GB")


if __name__ == "__main__":
    main()
