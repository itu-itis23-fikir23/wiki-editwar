"""Kavga grafı v2: sadece v2 edit war epizotlarının İÇİNDEKİ revert'lerden.

07_graph.py bütün bot dışı revert'leri kullanıyor; o yüzden grafın merkezinde vandalizm
devriyeleri çıkıyor (en çok geri alma yapanlar onlar). Bu betik 07_graph.py'yi değiştirmez,
onun hesaplama fonksiyonlarını (NetworkX / GraphFrames) aynen kullanır; sadece kenarları
04b'nin bulduğu edit war'lardan kurar:

  conflict : A -> B, A'nın B'yi bir edit war epizotu içinde geri alma sayısı
  alliance : A ile C, AYNI epizotta AYNI kişiyi (B) geri aldılarsa "aynı tarafta"

Ayrıca rapor için betimsel istatistikler basar: epizot başına katılımcı, 1'e 1 / 1'e çok
kavga payı, kaç farklı kavgaya karışan "tekrarlayan" kullanıcılar.

Kullanım:
  LOCAL=1 python src/07b_graph_v2.py [--engine networkx|graphframes] [--end-date YYYY-MM-DD]
Girdi : parquet/reverts_enriched (04a), parquet/editwar_episodes_v2 (04b)
Çıktı : parquet/graph_v2/{conflict_edges, alliance_edges, node_metrics (hash'li), node_features_ml}
"""
import argparse
import importlib.util
import os

from pyspark.sql import functions as F

import common as C


def _load(name, file):
    spec = importlib.util.spec_from_file_location(name, os.path.join(os.path.dirname(__file__), file))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


G = _load("graph_v1", "07_graph.py")
V2 = _load("editwar_v2", "04b_editwar_v2.py")


def war_reverts(spark, end_date=None):
    e = spark.read.parquet(C.path("parquet", "reverts_enriched"))
    e = e.filter(~F.col("reverter_is_bot") & ~F.col("reverted_is_bot"))
    e = e.withColumn("vand", V2.vandal_flag(e)).filter(~F.col("vand"))
    e = e.dropDuplicates(["reverting_rev", "reverted"])
    wars = spark.read.parquet(C.path("parquet", "editwar_episodes_v2")).select("page_id", "ep", "start", "end")
    if end_date:
        wars = wars.filter(F.to_date("end") <= F.lit(end_date).cast("date"))
    w = e.join(wars, (e.page_id == wars.page_id) & (e.revert_ts >= wars.start) & (e.revert_ts <= wars.end))
    return w.select(e.page_id, "ep", "reverting_rev", "reverter", "reverted", "revert_ts")


def build_edges(w):
    conflict = (w.groupBy(F.col("reverter").alias("src"), F.col("reverted").alias("dst"))
                .agg(F.count("*").alias("n")))
    x = w.select("page_id", "ep", "reverter", "reverted").distinct()
    a, b = x.alias("a"), x.alias("b")
    alliance = (a.join(b, (F.col("a.page_id") == F.col("b.page_id")) & (F.col("a.ep") == F.col("b.ep"))
                       & (F.col("a.reverted") == F.col("b.reverted")) & (F.col("a.reverter") < F.col("b.reverter")))
                .groupBy(F.col("a.reverter").alias("src"), F.col("b.reverter").alias("dst"))
                .agg(F.count("*").alias("n")))
    return conflict, alliance


def describe(spark, w):
    wars = spark.read.parquet(C.path("parquet", "editwar_episodes_v2"))
    n = wars.count()
    one_v_one = wars.filter("n_users = 2").count()
    print(f"edit war epizotu: {n} | 1'e 1 (2 kişi): {one_v_one} ({100.0 * one_v_one / max(n, 1):.1f}%) | "
          f"3+ kişi: {n - one_v_one}")
    wars.select(F.expr("percentile_approx(n_users, array(0.5, 0.9, 0.99))").alias("katilimci_p50_p90_p99"),
                F.expr("percentile_approx(n_reverts, array(0.5, 0.9, 0.99))").alias("revert_p50_p90_p99")).show(truncate=False)
    part = (w.select("page_id", "ep", F.col("reverter").alias("u"))
            .union(w.select("page_id", "ep", F.col("reverted").alias("u"))).distinct())
    per_user = part.groupBy("u").agg(F.countDistinct("page_id", "ep").alias("n_wars"),
                                     F.countDistinct("page_id").alias("n_pages"))
    tot = per_user.count()
    for k in (2, 3, 5, 10):
        c = per_user.filter(F.col("n_wars") >= k).count()
        print(f"  en az {k:>2} farklı kavgaya karışan kullanıcı: {c} ({100.0 * c / max(tot, 1):.2f}% / {tot})")
    # kavgaların ne kadarına "tekrarlayan" (>=3 kavga) biri karışmış
    rep = per_user.filter(F.col("n_wars") >= 3).select("u")
    wars_with_rep = part.join(rep, "u").select("page_id", "ep").distinct().count()
    print(f"  en az bir 'tekrarlayan' (>=3 kavga) kullanıcının karıştığı kavga: {wars_with_rep} "
          f"({100.0 * wars_with_rep / max(n, 1):.1f}%)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", choices=["networkx", "graphframes"], default="networkx")
    ap.add_argument("--end-date", default=None, help="sadece bu tarihe kadar biten kavgalar (ML sızıntı önlemi)")
    a = ap.parse_args()

    pk = [C.graphframes_package()] if a.engine == "graphframes" else None
    spark = C.get_spark("07b_graph_v2", extra_packages=pk)
    out = C.path("parquet", "graph_v2")
    with C.Timer() as t:
        w = war_reverts(spark, a.end_date).cache()
        print("kavga içindeki revert:", w.count())
        conflict, alliance = build_edges(w)
        G.hashed(conflict, ["src", "dst"]).write.mode("overwrite").parquet(out + "/conflict_edges")
        G.hashed(alliance, ["src", "dst"]).write.mode("overwrite").parquet(out + "/alliance_edges")
        print(f"conflict kenarı: {conflict.count()} | alliance kenarı: {alliance.count()} | end_date={a.end_date}")
        if a.engine == "networkx":
            nodes, nv, ne, ncc, ncomm = G.run_networkx(conflict, alliance)
            print(f"düğüm: {nv} kenar: {ne} | karşılıklı bileşen: {ncc} | ittifak topluluğu: {ncomm}")
            raw = spark.createDataFrame(
                nodes, "id string, pagerank double, mutual_component long, alliance_community long, "
                       "in_degree long, out_degree long")
        else:
            raw = G.run_graphframes(spark, conflict, alliance)
        raw.withColumnRenamed("id", "ukey").write.mode("overwrite").parquet(out + "/node_features_ml")
        G.hashed(raw, ["id"]).write.mode("overwrite").parquet(out + "/node_metrics")
    C.log_bench("conflict_graph_v2", a.engine, os.environ.get("SIZE_LABEL", "current"), t.seconds,
                f"end_date={a.end_date}")

    describe(spark, w)
    nm = spark.read.parquet(out + "/node_metrics")
    print("\nPageRank'e göre en merkezi 10 düğüm (hash'li):")
    nm.orderBy(F.desc("pagerank")).show(10, truncate=False)
    print("En büyük ittifak toplulukları (boyut):")
    (nm.filter("alliance_community IS NOT NULL").groupBy("alliance_community").count()
     .orderBy(F.desc("count")).show(10))


if __name__ == "__main__":
    main()
