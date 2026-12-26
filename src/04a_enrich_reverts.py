"""Adım 5b: zenginleştirilmiş revert tablosu (kavga tanımı v2'nin girdisi).

03_reverts.py'nin ürettiği her (geri alan, geri alınan) satırına iki tarafın bilgilerini ekler:
  * anonim / geçici hesap mı, o anki toplam düzenleme sayısı, hesap yaşı (gün)
  * kullanıcı grupları (rollbacker, sysop, extendedconfirmed ...)
  * geri alma aracı/etiketi (rollback, undo, twinkle, huggle ...) ve düzenleme özeti
  * geri alınan düzenlemenin bayt farkı
Ayrıca sayfa başına özet istatistik (page_stats) yazar: toplam düzenleme, editör, aktif gün.

Kullanım:
  LOCAL=1 DATA_DIR=runs/1y python src/04a_enrich_reverts.py [--export DIR]
Girdi : parquet/reverts (03), parquet/revisions (01), parquet/revert_meta (01b)
Çıktı : parquet/reverts_enriched, parquet/page_stats
        --export DIR verilirse ikisinin tek parçalı kopyası DIR/<ad>/ altına da yazılır.
"""
import argparse
import os

from pyspark.sql import functions as F

import common as C


def side(rev, meta, prefix):
    """revisions + revert_meta'dan bir taraf (rr_ = geri alan, rd_ = geri alınan) için sütunlar."""
    r = rev.select(
        "revision_id",
        *[F.col(c).alias(f"{prefix}{a}") for c, a in [
            ("event_user_is_anonymous", "anon"),
            ("event_user_is_temporary", "temp"),
            ("event_user_revision_count", "revcount"),
            ("revision_text_bytes_diff", "bytes_diff"),
            ("revision_minor_edit", "minor"),
        ] if c in rev.columns],
    )
    m = meta.select(
        "revision_id",
        F.col("tags").alias(f"{prefix}tags"),
        F.col("comment").alias(f"{prefix}comment"),
        F.col("user_groups").alias(f"{prefix}groups"),
        F.col("first_edit_ts").alias(f"{prefix}first_edit_ts"),
    )
    return r.join(m, "revision_id", "left")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--export", default=None, help="tek dosyalık kopyaların yazılacağı yerel klasör")
    a = ap.parse_args()

    spark = C.get_spark("04a_enrich_reverts")
    rv = spark.read.parquet(C.path("parquet", "reverts"))
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    meta = spark.read.parquet(C.path("parquet", "revert_meta"))

    rd = side(rev, meta, "rd_").withColumnRenamed("revision_id", "reverted_rev")
    rr = side(rev, meta, "rr_").withColumnRenamed("revision_id", "reverting_rev")
    e = rv.join(rd, "reverted_rev", "left").join(rr, "reverting_rev", "left")
    for p in ("rd_", "rr_"):
        e = e.withColumn(
            f"{p}age_days",
            (F.col("revert_ts").cast("long") - F.col(f"{p}first_edit_ts").cast("long")) / 86400.0,
        ).drop(f"{p}first_edit_ts")

    with C.Timer() as t:
        e.write.mode("overwrite").parquet(C.path("parquet", "reverts_enriched"))
    e = spark.read.parquet(C.path("parquet", "reverts_enriched"))
    print("reverts_enriched satırı:", e.count())
    print("meta eşleşme oranı (rr_tags veya rr_comment dolu):",
          round(e.filter(F.col("rr_tags").isNotNull() | F.col("rr_comment").isNotNull()).count()
                / max(e.count(), 1), 4))

    rev_u = C.add_ukey(rev, rev.columns)
    title_cols = [c for c in ("page_title", "page_title_historical") if c in rev_u.columns]
    ps = rev_u.groupBy("page_id").agg(
        F.count("*").alias("n_edits"),
        F.countDistinct("ukey").alias("n_editors"),
        F.countDistinct(F.to_date("event_timestamp")).alias("n_active_days"),
        *([F.last(F.coalesce(*[F.col(c) for c in title_cols]), ignorenulls=True).alias("page_title")]
          if title_cols else []),
    )
    ps.write.mode("overwrite").parquet(C.path("parquet", "page_stats"))
    print("page_stats satırı:", spark.read.parquet(C.path("parquet", "page_stats")).count())

    C.log_bench("enrich_reverts", os.environ.get("MODE_LABEL", "spark-local"),
                os.environ.get("SIZE_LABEL", "1month"), t.seconds)

    if a.export:
        out_root = os.path.abspath(a.export)
        for name in ("reverts_enriched", "page_stats"):
            df = spark.read.parquet(C.path("parquet", name))
            dst = os.path.join(out_root, name)
            df.coalesce(1).write.mode("overwrite").parquet("file://" + dst)
            print("dışa aktarıldı:", dst)

if __name__ == "__main__":
    main()
