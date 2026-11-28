"""Çatışma grafı ve 'ittifak' grafı.

Kullanım:
  LOCAL=1 python src/07_graph.py --engine networkx      # kolay, tek makine (önce bunu deneyin)
  LOCAL=1 python src/07_graph.py --engine graphframes   # proposal'daki GraphFrames (ilk çalıştırmada paket indirir)

Kenar tanımları:
  * conflict : A -> B, A'nın B'nin düzenlemesini geri alma sayısı (botlar hariç).
               'karşılıklı' alt graf = hem A->B hem B->A olan kenarlar.
  * alliance : A ile C, AYNI sayfada AYNI kişiyi (B) geri almışlarsa 'aynı tarafta' sayılır.
               (Koordinasyon iddiası DEĞİL; sadece aynı tarafta durma.)
               Sadece conflict page-day'i olan sayfalarda hesaplanır (patlamaması için).
Çıktılar (data/parquet/graph/): conflict_edges, alliance_edges, node_metrics, communities
Raporda kullanıcı adlarını hash'leyin (ukey zaten id ya da IP/ad olabilir -> hash'lenmiş sürüm yazılır).
"""
import argparse

from pyspark.sql import functions as F

import common as C


def build_edges(spark):
    rv = spark.read.parquet(C.path("parquet", "reverts"))
    rv = rv.filter(~F.col("reverter_is_bot") & ~F.col("reverted_is_bot"))
    conflict = (rv.groupBy("reverter", "reverted").agg(F.count("*").alias("n"))
                  .withColumnRenamed("reverter", "src").withColumnRenamed("reverted", "dst"))
    cp = spark.read.parquet(C.path("parquet", "conflict_page_days")).select("page_id").distinct()
    rvc = rv.join(cp, "page_id").select("page_id", "reverter", "reverted").distinct()
    a = rvc.alias("a")
    b = rvc.alias("b")
    alliance = (a.join(b, (F.col("a.page_id") == F.col("b.page_id")) &
                       (F.col("a.reverted") == F.col("b.reverted")) &
                       (F.col("a.reverter") < F.col("b.reverter")))
                 .groupBy(F.col("a.reverter").alias("src"), F.col("b.reverter").alias("dst"))
                 .agg(F.count("*").alias("n")))
    return conflict, alliance


def hashed(df, cols, salt="wiki-editwar"):
    for c in cols:
        df = df.withColumn(c, F.sha2(F.concat(F.lit(salt), F.col(c).cast("string")), 256).substr(1, 10))
    return df


def run_networkx(conflict, alliance, out):
    import networkx as nx

    # (toPandas yerine collect: Python 3.12+/PySpark 3.5'te distutils sorunu çıkmasın diye)
    ce = [(r["src"], r["dst"], r["n"]) for r in conflict.collect()]
    ae = [(r["src"], r["dst"], r["n"]) for r in alliance.collect()]
    g = nx.DiGraph()
    g.add_weighted_edges_from(ce)
    pr = nx.pagerank(g, weight="weight")
    und = nx.Graph()
    for s, d, n in g.edges(data="weight"):
        if g.has_edge(d, s):
            und.add_edge(s, d, weight=n)
    cc = list(nx.connected_components(und))
    comp = {}
    for i, c in enumerate(sorted(cc, key=len, reverse=True)):
        for u in c:
            comp[u] = i
    # topluluk: ittifak grafında label propagation
    ag = nx.Graph()
    ag.add_weighted_edges_from(ae)
    comms = {}
    if ag.number_of_edges():
        for i, c in enumerate(nx.algorithms.community.asyn_lpa_communities(ag, weight="weight", seed=1)):
            for u in c:
                comms[u] = i
    nodes = [(u, float(pr[u]), comp.get(u), comms.get(u)) for u in g.nodes()]
    return nodes, len(g), g.number_of_edges(), len(cc), len(set(comms.values()))


def run_graphframes(spark, conflict, alliance):
    from graphframes import GraphFrame

    spark.sparkContext.setCheckpointDir(C.path("tmp", "graphframes-ckpt"))
    v = (conflict.select(F.col("src").alias("id")).union(conflict.select(F.col("dst").alias("id")))
         .distinct())
    g = GraphFrame(v, conflict.withColumnRenamed("n", "weight"))
    pr = g.pageRank(resetProbability=0.15, maxIter=10).vertices.select("id", F.col("pagerank"))
    e = conflict.alias("x").join(conflict.alias("y"), (F.col("x.src") == F.col("y.dst")) &
                                 (F.col("x.dst") == F.col("y.src"))).select(F.col("x.src").alias("src"),
                                                                         F.col("x.dst").alias("dst"))
    mutual = GraphFrame(v, e)
    cc = mutual.connectedComponents().select("id", F.col("component").alias("mutual_component"))
    av = (alliance.select(F.col("src").alias("id")).union(alliance.select(F.col("dst").alias("id"))).distinct())
    ag = GraphFrame(av, alliance)
    lp = ag.labelPropagation(maxIter=5).select("id", F.col("label").alias("alliance_community"))
    nodes = pr.join(cc, "id", "left").join(lp, "id", "left")
    return nodes


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", choices=["networkx", "graphframes"], default="networkx")
    a = ap.parse_args()
    pk = [C.graphframes_package()] if a.engine == "graphframes" else None
    spark = C.get_spark("07_graph", extra_packages=pk)
    conflict, alliance = build_edges(spark)
    out = C.path("parquet", "graph")
    hashed(conflict, ["src", "dst"]).write.mode("overwrite").parquet(out + "/conflict_edges")
    hashed(alliance, ["src", "dst"]).write.mode("overwrite").parquet(out + "/alliance_edges")
    print("conflict kenarı:", conflict.count(), "| alliance kenarı:", alliance.count())

    if a.engine == "networkx":
        nodes, nv, ne, ncc, ncomm = run_networkx(conflict, alliance, out)
        print(f"düğüm: {nv} kenar: {ne} | karşılıklı bileşen: {ncc} | ittifak topluluğu: {ncomm}")
        sdf = spark.createDataFrame(
            nodes, "id string, pagerank double, mutual_component long, alliance_community long")
    else:
        sdf = run_graphframes(spark, conflict, alliance)
    sdf = hashed(sdf, ["id"])
    sdf.write.mode("overwrite").parquet(out + "/node_metrics")
    print("\nPageRank'e göre en merkezi 10 düğüm (hash'li):")
    sdf.orderBy(F.desc("pagerank")).show(10, truncate=False)
    print("En büyük ittifak toplulukları (boyut):")
    (sdf.filter("alliance_community IS NOT NULL").groupBy("alliance_community").count()
        .orderBy(F.desc("count")).show(5))


if __name__ == "__main__":
    main()
