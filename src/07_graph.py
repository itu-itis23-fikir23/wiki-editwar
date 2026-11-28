"""Çatışma grafı ve 'ittifak' grafı (NetworkX veya dağıtık GraphFrames).

Kullanım:
  LOCAL=1 python src/07_graph.py --engine networkx      # tek makine hızlı test
  LOCAL=1 python src/07_graph.py --engine graphframes   # proposal'daki dağıtık GraphFrames
  LOCAL=1 python src/07_graph.py --engine graphframes --end-date 2026-02-20  # ML sızıntı önlemi

Kenar tanımları:
  * conflict : A -> B, A'nın B'nin düzenlemesini geri alma sayısı (botlar hariç).
               'karşılıklı' alt graf = hem A->B hem B->A olan kenarlar.
  * alliance : A ile C, AYNI sayfada AYNI kişiyi (B) geri almışlarsa 'aynı tarafta' sayılır.
               (Koordinasyon iddiası DEĞİL; sadece aynı tarafta durma.)
               Sadece conflict page-day'i olan sayfalarda hesaplanır (patlamaması için).

Çıktılar (data/parquet/graph/):
  - conflict_edges, alliance_edges, node_metrics (rapor için hash'li kimlikler)
  - node_features_ml (08_ml.py için ham ukey ile: ukey, pagerank, mutual_component,
                      alliance_community, in_degree, out_degree)
"""
import argparse

from pyspark.sql import functions as F

import common as C


def build_edges(spark, end_date=None):
    rv = spark.read.parquet(C.path("parquet", "reverts"))
    rv = rv.filter(~F.col("reverter_is_bot") & ~F.col("reverted_is_bot"))
    cd = spark.read.parquet(C.path("parquet", "conflict_page_days"))

    if end_date:
        rv = rv.filter(F.to_date("revert_ts") <= F.lit(end_date).cast("date"))
        cd = cd.filter(F.col("day") <= F.lit(end_date).cast("date"))

    conflict = (
        rv.groupBy("reverter", "reverted")
        .agg(F.count("*").alias("n"))
        .withColumnRenamed("reverter", "src")
        .withColumnRenamed("reverted", "dst")
    )
    cp = cd.select("page_id").distinct()
    rvc = rv.join(cp, "page_id").select("page_id", "reverter", "reverted").distinct()
    a = rvc.alias("a")
    b = rvc.alias("b")
    alliance = (
        a.join(
            b,
            (F.col("a.page_id") == F.col("b.page_id"))
            & (F.col("a.reverted") == F.col("b.reverted"))
            & (F.col("a.reverter") < F.col("b.reverter")),
        )
        .groupBy(F.col("a.reverter").alias("src"), F.col("b.reverter").alias("dst"))
        .agg(F.count("*").alias("n"))
    )
    return conflict, alliance


def hashed(df, cols, salt="wiki-editwar"):
    for c in cols:
        df = df.withColumn(
            c, F.sha2(F.concat(F.lit(salt), F.col(c).cast("string")), 256).substr(1, 10)
        )
    return df


def run_networkx(conflict, alliance):
    import networkx as nx

    ce = [(r["src"], r["dst"], r["n"]) for r in conflict.collect()]
    ae = [(r["src"], r["dst"], r["n"]) for r in alliance.collect()]
    g = nx.DiGraph()
    g.add_weighted_edges_from(ce)
    pr = nx.pagerank(g, weight="weight") if g.number_of_nodes() else {}

    und = nx.Graph()
    for s, d, n in g.edges(data="weight"):
        if g.has_edge(d, s):
            und.add_edge(s, d, weight=n)
    cc = list(nx.connected_components(und))
    comp = {}
    for i, c in enumerate(sorted(cc, key=len, reverse=True)):
        for u in c:
            comp[u] = i

    ag = nx.Graph()
    ag.add_weighted_edges_from(ae)
    comms = {}
    if ag.number_of_edges():
        for i, c in enumerate(nx.algorithms.community.asyn_lpa_communities(ag, weight="weight", seed=1)):
            for u in c:
                comms[u] = i

    nodes = [
        (
            u,
            float(pr.get(u, 0.0)),
            comp.get(u),
            comms.get(u),
            int(g.in_degree(u)),
            int(g.out_degree(u)),
        )
        for u in g.nodes()
    ]
    return nodes, len(g), g.number_of_edges(), len(cc), len(set(comms.values()))


def run_graphframes(spark, conflict, alliance):
    from graphframes import GraphFrame

    spark.sparkContext.setCheckpointDir("/tmp/graphframes-ckpt")
    v = (
        conflict.select(F.col("src").alias("id"))
        .union(conflict.select(F.col("dst").alias("id")))
        .distinct()
    )
    g = GraphFrame(v, conflict.withColumnRenamed("n", "weight"))
    pr = g.pageRank(resetProbability=0.15, maxIter=10).vertices.select("id", F.col("pagerank"))
    in_deg = g.inDegrees.withColumnRenamed("inDegree", "in_degree")
    out_deg = g.outDegrees.withColumnRenamed("outDegree", "out_degree")

    e = (
        conflict.alias("x")
        .join(
            conflict.alias("y"),
            (F.col("x.src") == F.col("y.dst")) & (F.col("x.dst") == F.col("y.src")),
        )
        .select(F.col("x.src").alias("src"), F.col("x.dst").alias("dst"))
    )
    mutual = GraphFrame(v, e)
    # algorithm="graphx" prevents Catalyst plan explosion and OOM in Spark 3.5
    cc = mutual.connectedComponents(algorithm="graphx").select("id", F.col("component").alias("mutual_component"))

    av = (
        alliance.select(F.col("src").alias("id"))
        .union(alliance.select(F.col("dst").alias("id")))
        .distinct()
    )
    if alliance.head(1):
        ag = GraphFrame(av, alliance)
        lp = ag.labelPropagation(maxIter=5).select("id", F.col("label").alias("alliance_community"))
    else:
        lp = av.withColumn("alliance_community", F.lit(None).cast("long"))

    nodes = (
        pr.join(cc, "id", "left")
        .join(lp, "id", "left")
        .join(in_deg, "id", "left")
        .join(out_deg, "id", "left")
        .fillna({"in_degree": 0, "out_degree": 0})
    )
    return nodes


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", choices=["networkx", "graphframes"], default="networkx")
    ap.add_argument(
        "--end-date",
        default=None,
        help="YYYY-MM-DD kesim tarihi (sadece bu tarihe kadar revert'ler -> ML sızıntı önlemi).",
    )
    a = ap.parse_args()

    pk = [C.graphframes_package()] if a.engine == "graphframes" else None
    spark = C.get_spark("07_graph", extra_packages=pk)
    with C.Timer() as t:
        conflict, alliance = build_edges(spark, end_date=a.end_date)
        out = C.path("parquet", "graph")
        hashed(conflict, ["src", "dst"]).write.mode("overwrite").parquet(out + "/conflict_edges")
        hashed(alliance, ["src", "dst"]).write.mode("overwrite").parquet(out + "/alliance_edges")
        nc, na = conflict.count(), alliance.count()
        print(f"conflict kenarı: {nc} | alliance kenarı: {na} | end_date={a.end_date}")

        if a.engine == "networkx":
            nodes, nv, ne, ncc, ncomm = run_networkx(conflict, alliance)
            print(f"düğüm: {nv} kenar: {ne} | karşılıklı bileşen: {ncc} | ittifak topluluğu: {ncomm}")
            raw_sdf = spark.createDataFrame(
                nodes,
                "id string, pagerank double, mutual_component long, alliance_community long, in_degree long, out_degree long",
            )
        else:
            raw_sdf = run_graphframes(spark, conflict, alliance)

        # ML join'i için ham anahtarlı (ukey) özellik tablosu
        raw_sdf.withColumnRenamed("id", "ukey").write.mode("overwrite").parquet(out + "/node_features_ml")

        # Rapor ve paylaşım için kimlikleri hash'li tablo
        sdf_hashed = hashed(raw_sdf, ["id"])
        sdf_hashed.write.mode("overwrite").parquet(out + "/node_metrics")

    C.log_bench("conflict_graph", a.engine, "current", t.seconds, f"end_date={a.end_date}")
    print("\nPageRank'e göre en merkezi 10 düğüm (hash'li):")
    spark.read.parquet(out + "/node_metrics").orderBy(F.desc("pagerank")).show(10, truncate=False)
    print("En büyük ittifak toplulukları (boyut):")
    (
        spark.read.parquet(out + "/node_metrics")
        .filter("alliance_community IS NOT NULL")
        .groupBy("alliance_community")
        .count()
        .orderBy(F.desc("count"))
        .show(5)
    )


if __name__ == "__main__":
    main()
