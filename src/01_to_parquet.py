"""Adım 3: Ham TSV(.bz2) -> Parquet (yıl-ay bölümlü + isteğe bağlı page_id bucketed tablo).

Kullanım:
  LOCAL=1 python src/01_to_parquet.py
  LOCAL=1 BUCKETS=32 python src/01_to_parquet.py   # + co-located self-join için bucketed tablo
  (sentetik test:  LOCAL=1 COLS_FILE=data/cols_synthetic.txt python src/01_to_parquet.py)

Girdi : data/raw/*.tsv.bz2        (RAW_GLOB ile değiştirilebilir)
Çıktı :
  - data/parquet/revisions/ym=YYYY-MM/...        (yıl-ay partitioned Parquet)
  - revisions_bucketed (Hive table, BUCKETS>0)   (page_id bucketed + sorted, shuffle-free self-join)
Süre results/benchmarks.csv içine yazılır.
"""
import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

import common as C

COLS_FILE = os.environ.get("COLS_FILE", "src/cols.txt")
RAW_GLOB = os.environ.get("RAW_GLOB", C.path("raw", "*.tsv.bz2"))
SIZE = os.environ.get("SIZE_LABEL", "1month")
BUCKETS = int(os.environ.get("BUCKETS", "32"))

LONG = [
    "page_id",
    "revision_id",
    "event_user_id",
    "revision_text_bytes",
    "revision_text_bytes_diff",
    "revision_first_identity_reverting_revision_id",
    "revision_seconds_to_identity_revert",
    "event_user_revision_count",
    "event_user_seconds_since_previous_revision",
    "page_revision_count",
    "page_seconds_since_previous_revision",
]

# Bellek için sütun budama: sonraki adımların + DePP ML özelliklerinin kullandığı sütunlar.
KEEP = [
    "wiki_db",
    "event_timestamp",
    "event_user_id",
    "event_user_text_historical",
    "event_user_text",
    "event_user_is_bot_by",
    "event_user_is_bot_by_historical",
    "event_user_blocks_historical",
    "event_user_is_anonymous",
    "event_user_is_temporary",
    "event_user_revision_count",
    "event_user_seconds_since_previous_revision",
    "page_id",
    "page_title",
    "page_title_historical",
    "page_namespace",
    "page_revision_count",
    "page_seconds_since_previous_revision",
    "revision_id",
    "revision_parent_id",
    "revision_text_bytes",
    "revision_text_bytes_diff",
    "revision_is_identity_reverted",
    "revision_first_identity_reverting_revision_id",
    "revision_seconds_to_identity_revert",
    "revision_is_identity_revert",
    "revision_minor_edit",
]

BOOL = [
    "revision_is_identity_reverted",
    "revision_is_identity_revert",
    "revision_minor_edit",
    "event_user_is_anonymous",
    "event_user_is_temporary",
    "page_namespace_is_content_historical",
]


def read_raw(spark, cols):
    schema = T.StructType([T.StructField(c, T.StringType()) for c in cols])
    return (
        spark.read.option("sep", "\t")
        .option("header", "false")
        .option("quote", "\u0000")
        .option("escape", "\u0000")
        .option("nullValue", "")
        .schema(schema)
        .csv(RAW_GLOB)
    )


def main():
    cols = [l.strip() for l in open(COLS_FILE) if l.strip()]
    spark = C.get_spark("01_to_parquet", enable_hive=(BUCKETS > 0))
    mode_label = os.environ.get("MODE_LABEL", "spark-local")

    with C.Timer() as t:
        df = read_raw(spark, cols)
        for c in LONG:
            if c in df.columns:
                df = df.withColumn(c, F.col(c).cast("long"))
        for c in BOOL:
            if c in df.columns:
                df = df.withColumn(c, F.col(c) == "true")
        df = df.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        df = df.withColumn("ym", F.date_format("event_timestamp", "yyyy-MM"))
        rev = df.filter((F.col("event_entity") == "revision") & (F.col("event_type") == "create"))

        # Kapsam: varsayılan sadece makaleler (page_namespace 0). Hepsi için NAMESPACES=all
        ns = os.environ.get("NAMESPACES", "0")
        if ns != "all" and "page_namespace" in rev.columns:
            rev = rev.filter(F.col("page_namespace").isin(ns.split(",")))

        rev = rev.select(*[c for c in KEEP if c in rev.columns], "ym")
        rev.write.mode("overwrite").partitionBy("ym").parquet(C.path("parquet", "revisions"))

    n = spark.read.parquet(C.path("parquet", "revisions")).count()
    print(f"yazılan revizyon satırı (partitioned): {n}")
    C.log_bench("to_parquet", mode_label, SIZE, t.seconds)

    # Co-located self-join için page_id bazlı bucketed + sorted Parquet tablosu
    if BUCKETS > 0:
        with C.Timer() as tb:
            rev_p = spark.read.parquet(C.path("parquet", "revisions"))
            spark.sql("DROP TABLE IF EXISTS revisions_bucketed")
            (
                rev_p.write.format("parquet")
                .mode("overwrite")
                .bucketBy(BUCKETS, "page_id")
                .sortBy("page_id", "revision_id")
                .saveAsTable("revisions_bucketed")
            )
        print(f"yazılan bucketed tablo: revisions_bucketed ({BUCKETS} bucket, page_id)")
        C.log_bench("to_parquet_bucketed", mode_label, SIZE, tb.seconds, f"buckets={BUCKETS}")


if __name__ == "__main__":
    main()
