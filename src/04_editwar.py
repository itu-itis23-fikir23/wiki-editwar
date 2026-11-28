"""Adım 6: Edit war etiketleme (karşılıklı revert, 3RR, M-statistic).

Kullanım: LOCAL=1 python src/04_editwar.py [--include-bots]
Çıktılar:
  data/parquet/conflict_page_days   (page_id, day, mutual_pairs, mutual_reverts)
  data/parquet/rr3_violations       (page_id, day, reverter, n)   <- takvim günü yaklaşımı
  data/parquet/m_statistic          (page_id, M, n_pairs, n_editors)

TANIMLAR (üç kişi oturup DONDURUN; ML etiketi ve alarmlar buna bağlı):
  * conflict page-day : aynı sayfada, aynı günde, iki kullanıcı birbirini İKİ YÖNDE de geri aldı.
  * 3RR ihlali       : aynı kullanıcı aynı sayfada aynı takvim gününde >3 revert.
                       (Gerçek kural 24 saatlik kayan pencere; streaming betiğinde onu yapıyoruz.)
  * M-statistic      : Sumi et al. 2011. M = E * sum(min(N_i, N_j)) ; toplam karşılıklı revert
                       çiftleri üzerinden, en büyük çift hariç; E = karşılıklı revert yapan editör sayısı,
                       N = editörün o sayfadaki düzenleme sayısı.
Varsayılan olarak botlar hariç tutulur (iki taraf da bot olmayan revert'ler).
"""
import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F

import common as C


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--include-bots", action="store_true")
    ap.add_argument("--min-pairs", type=int, default=1)
    a = ap.parse_args()

    spark = C.get_spark("04_editwar")
    rv = spark.read.parquet(C.path("parquet", "reverts"))
    if not a.include_bots:
        rv = rv.filter(~F.col("reverter_is_bot") & ~F.col("reverted_is_bot"))
    rv = rv.withColumn("day", F.to_date("revert_ts"))

    # --- karşılıklı revert çiftleri (sayfa, gün) ---
    pairs = (rv.withColumn("u1", F.least("reverter", "reverted"))
               .withColumn("u2", F.greatest("reverter", "reverted"))
               .groupBy("page_id", "day", "u1", "u2")
               .agg(F.count("*").alias("n"), F.countDistinct("reverter").alias("directions"))
               .filter("directions = 2"))
    conflict_days = (pairs.groupBy("page_id", "day")
                     .agg(F.count("*").alias("mutual_pairs"), F.sum("n").alias("mutual_reverts"))
                     .filter(F.col("mutual_pairs") >= a.min_pairs))
    conflict_days.write.mode("overwrite").parquet(C.path("parquet", "conflict_page_days"))
    cd = spark.read.parquet(C.path("parquet", "conflict_page_days"))
    print("conflict page-days:", cd.count(), "| farklı sayfa:", cd.select("page_id").distinct().count())
    cd.orderBy(F.desc("mutual_reverts")).show(10)

    # --- 3RR (takvim günü) ---
    rr3 = rv.groupBy("page_id", "day", "reverter").count().filter("count > 3").withColumnRenamed("count", "n")
    rr3.write.mode("overwrite").parquet(C.path("parquet", "rr3_violations"))
    print("3RR ihlali (sayfa-gün-kullanıcı):", spark.read.parquet(C.path("parquet", "rr3_violations")).count())

    # --- M-statistic (tüm dönem, sayfa başına) ---
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    rev = C.add_ukey(rev, rev.columns).filter("ukey IS NOT NULL")
    edits = rev.groupBy("page_id", "ukey").agg(F.count("*").alias("n_edits"))
    mp = (rv.withColumn("u1", F.least("reverter", "reverted"))
            .withColumn("u2", F.greatest("reverter", "reverted"))
            .groupBy("page_id", "u1", "u2")
            .agg(F.countDistinct("reverter").alias("directions"))
            .filter("directions = 2").drop("directions"))
    e1 = edits.withColumnRenamed("ukey", "u1").withColumnRenamed("n_edits", "n1")
    e2 = edits.withColumnRenamed("ukey", "u2").withColumnRenamed("n_edits", "n2")
    mp = (mp.join(e1, ["page_id", "u1"], "left").join(e2, ["page_id", "u2"], "left")
            .withColumn("w", F.least(F.coalesce("n1", F.lit(0)), F.coalesce("n2", F.lit(0)))))
    w = Window.partitionBy("page_id").orderBy(F.desc("w"))
    mp = mp.withColumn("rank", F.row_number().over(w))
    editors = (mp.select("page_id", F.col("u1").alias("u")).union(mp.select("page_id", F.col("u2").alias("u")))
                 .distinct().groupBy("page_id").agg(F.count("*").alias("E")))
    m = (mp.filter("rank > 1").groupBy("page_id").agg(F.sum("w").alias("sw"), F.count("*").alias("n_pairs"))
           .join(editors, "page_id")
           .withColumn("M", F.col("E") * F.col("sw"))
           .select("page_id", "M", "n_pairs", F.col("E").alias("n_editors")))
    m.write.mode("overwrite").parquet(C.path("parquet", "m_statistic"))
    print("M-statistic en yüksek sayfalar:")
    spark.read.parquet(C.path("parquet", "m_statistic")).orderBy(F.desc("M")).show(10)


if __name__ == "__main__":
    main()
