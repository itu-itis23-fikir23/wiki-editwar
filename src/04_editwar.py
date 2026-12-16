"""Adım 6: Edit war etiketleme (karşılıklı revert, 24s kayan pencere 3RR, M-statistic, dışsal doğrulama).

Kullanım:
  LOCAL=1 python src/04_editwar.py [--include-bots] [--controversial-list PATH]

Çıktılar:
  data/parquet/conflict_page_days   (page_id, day, mutual_pairs, mutual_reverts)
  data/parquet/rr3_violations       (page_id, day, reverter, n)   <- gerçek 24s kayan pencere!
  data/parquet/m_statistic          (page_id, [page_title], M, n_pairs, n_editors)
  results/controversial_validation.csv  (List_of_controversial_issues Precision@k, varsa)

TANIMLAR:
  * conflict page-day : aynı sayfada, aynı günde, iki kullanıcı birbirini İKİ YÖNDE de geri aldı.
  * 3RR ihlali        : aynı kullanıcı aynı sayfada 24 saatlik (86400 sn) kayan pencerede >3 geri alma
                        İŞLEMİ (reverting revizyon). Bir işlem birden çok revizyonu geri alabilir; tek sayılır.
  * M-statistic       : Sumi et al. 2011 / Yasseri et al. 2012.
                        M = E * sum(min(N_i, N_j)) ; toplam karşılıklı revert çiftleri üzerinden,
                        en büyük ağırlıklı çift hariç; E = karşılıklı revert yapan tekil editör sayısı,
                        N = editörün o sayfadaki düzenleme sayısı.
Varsayılan olarak botlar hariç tutulur (iki taraf da bot olmayan revert'ler).
"""
import argparse
import csv
import os

from pyspark.sql import Window
from pyspark.sql import functions as F

import common as C


def find_controversial_list(explicit_path=None):
    candidates = [
        explicit_path,
        os.path.join("reference", "controversial_issues.txt"),
        C.path("reference", "controversial_issues.txt"),
        os.path.join("..", "data", "reference", "controversial_issues.txt"),
    ]
    for p in candidates:
        if p and os.path.exists(p):
            return p
    return None


def evaluate_controversial_precision(m_df, ref_path, ks=(20, 50, 100, 200)):
    if "page_title" not in m_df.columns or not ref_path:
        return
    with open(ref_path, encoding="utf-8") as f:
        ref = {line.strip().lower().replace(" ", "_") for line in f if line.strip()}
    if not ref:
        return

    top_rows = (
        m_df.orderBy(F.desc("M"), F.desc("n_pairs"))
        .select("page_title", "M")
        .limit(max(ks))
        .collect()
    )
    ranked = [
        (r["page_title"] or "").strip().lower().replace(" ", "_")
        for r in top_rows
    ]

    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    out_csv = os.path.join(C.RESULTS_DIR, "controversial_validation.csv")
    rows = []
    print(f"\nList_of_controversial_issues doğrulaması ({len(ref)} referans makale):")
    for k in ks:
        sub = ranked[:k]
        if not sub:
            continue
        hits = sum(1 for t in sub if t in ref)
        prec = hits / float(len(sub))
        print(f"  Precision@{k:3d}: {prec:.4f} ({hits}/{len(sub)} eşleşme)")
        rows.append({"k": k, "evaluated": len(sub), "hits": hits, "precision_at_k": round(prec, 4)})

    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["k", "evaluated", "hits", "precision_at_k"])
        w.writeheader()
        w.writerows(rows)
    print("yazıldı:", out_csv)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--include-bots", action="store_true")
    ap.add_argument("--min-pairs", type=int, default=1)
    ap.add_argument("--controversial-list", default=None)
    a = ap.parse_args()

    spark = C.get_spark("04_editwar")
    rv = spark.read.parquet(C.path("parquet", "reverts"))
    if not a.include_bots:
        rv = rv.filter(~F.col("reverter_is_bot") & ~F.col("reverted_is_bot"))
    rv = rv.withColumn("day", F.to_date("revert_ts"))

    # --- karşılıklı revert çiftleri (sayfa, gün) ---
    pairs = (
        rv.withColumn("u1", F.least("reverter", "reverted"))
        .withColumn("u2", F.greatest("reverter", "reverted"))
        .groupBy("page_id", "day", "u1", "u2")
        .agg(F.count("*").alias("n"), F.countDistinct("reverter").alias("directions"))
        .filter("directions = 2")
    )
    conflict_days = (
        pairs.groupBy("page_id", "day")
        .agg(F.count("*").alias("mutual_pairs"), F.sum("n").alias("mutual_reverts"))
        .filter(F.col("mutual_pairs") >= a.min_pairs)
    )
    conflict_days.write.mode("overwrite").parquet(C.path("parquet", "conflict_page_days"))
    cd = spark.read.parquet(C.path("parquet", "conflict_page_days"))
    print("conflict page-days:", cd.count(), "| farklı sayfa:", cd.select("page_id").distinct().count())
    cd.orderBy(F.desc("mutual_reverts")).show(10)

    # --- 3RR (gerçek 24 saatlik kayan pencere: 86400 sn) ---
    # reverts tablosunda her satır bir GERİ ALINAN revizyon. Tek tıkla 4 revizyonu geri alan
    # biri 4 satır üretir; satır saymak bunu "24 saatte 4 revert" sanıyordu. 3RR'da sayılan şey
    # geri alma İŞLEMİ olduğu için önce reverting_rev başına tek satıra indiriyoruz.
    w_24h = (
        Window.partitionBy("page_id", "reverter")
        .orderBy(F.col("revert_ts").cast("long"))
        .rangeBetween(-86400, 0)
    )
    rr3_old = (  # karşılaştırma için eski (satır bazlı) sayım
        rv.withColumn("n_24h", F.count("*").over(w_24h))
        .filter("n_24h > 3")
        .select("page_id", "day", "reverter").distinct()
    )
    actions = rv.dropDuplicates(["reverting_rev"])
    rr3_events = (
        actions.withColumn("n_24h", F.count("*").over(w_24h))
        .filter("n_24h > 3")
    )
    rr3 = (
        rr3_events.groupBy("page_id", "day", "reverter")
        .agg(F.max("n_24h").alias("n"))
    )
    rr3.write.mode("overwrite").parquet(C.path("parquet", "rr3_violations"))
    print(
        "3RR ihlali (24s kayan pencere, sayfa-gün-kullanıcı):",
        spark.read.parquet(C.path("parquet", "rr3_violations")).count(),
        "| eski satır bazlı sayım:", rr3_old.count(),
    )

    # --- M-statistic (tüm dönem, sayfa başına) ---
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    rev = C.add_ukey(rev, rev.columns).filter("ukey IS NOT NULL")
    edits = rev.groupBy("page_id", "ukey").agg(F.count("*").alias("n_edits"))

    mp = (
        rv.withColumn("u1", F.least("reverter", "reverted"))
        .withColumn("u2", F.greatest("reverter", "reverted"))
        .groupBy("page_id", "u1", "u2")
        .agg(F.countDistinct("reverter").alias("directions"))
        .filter("directions = 2")
        .drop("directions")
    )
    e1 = edits.withColumnRenamed("ukey", "u1").withColumnRenamed("n_edits", "n1")
    e2 = edits.withColumnRenamed("ukey", "u2").withColumnRenamed("n_edits", "n2")
    mp = (
        mp.join(e1, ["page_id", "u1"], "left")
        .join(e2, ["page_id", "u2"], "left")
        .withColumn("w", F.least(F.coalesce("n1", F.lit(0)), F.coalesce("n2", F.lit(0))))
    )
    w = Window.partitionBy("page_id").orderBy(F.desc("w"))
    mp = mp.withColumn("rank", F.row_number().over(w))
    editors = (
        mp.select("page_id", F.col("u1").alias("u"))
        .union(mp.select("page_id", F.col("u2").alias("u")))
        .distinct()
        .groupBy("page_id")
        .agg(F.count("*").alias("E"))
    )
    m = (
        mp.filter("rank > 1")
        .groupBy("page_id")
        .agg(F.sum("w").alias("sw"), F.count("*").alias("n_pairs"))
        .join(editors, "page_id")
        .withColumn("M", F.col("E") * F.col("sw"))
        .select("page_id", "M", "n_pairs", F.col("E").alias("n_editors"))
    )

    if "page_title" in rv.columns:
        titles = rv.groupBy("page_id").agg(F.last("page_title", ignorenulls=True).alias("page_title"))
        m = m.join(titles, "page_id", "left").select("page_id", "page_title", "M", "n_pairs", "n_editors")

    m.write.mode("overwrite").parquet(C.path("parquet", "m_statistic"))
    m_saved = spark.read.parquet(C.path("parquet", "m_statistic"))
    print("M-statistic en yüksek sayfalar:")
    m_saved.orderBy(F.desc("M")).show(15, truncate=False)

    # Dışsal doğrulama (enwiki gerçek verisinde page_title varsa otomatik çalışır)
    ref_path = find_controversial_list(a.controversial_list)
    if ref_path and "page_title" in m_saved.columns:
        evaluate_controversial_precision(m_saved, ref_path)


if __name__ == "__main__":
    main()
