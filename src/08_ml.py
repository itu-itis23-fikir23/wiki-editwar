"""Edit war tahmini (MLlib) ve kural baseline'ıyla karşılaştırma.

Soru: Bir sayfada, t günü sonundaki bilgiye bakarak t+1 gününde edit war (conflict page-day) olur mu?

Kullanım:
  LOCAL=1 python src/08_ml.py --mode all     # tüm aday sayfalar
  LOCAL=1 python src/08_ml.py --mode onset   # sadece son 14 gündür sakin sayfalar: 'YENİ edit war başlar mı?'

Özellik Seti (Proposal + DePP [Spezzano 2019] + GraphFrames):
  * Temel aktivite & büyüme : n_edits, n_editors, edits_3, edits_7, edit_growth, n_reverts, n_reverters,
                              reverts_3, reverts_7, revert_share, revert_growth, reverts_per_editor
  * DePP literatür sinyali  : log_avg_sec_between_revs, log_min_sec_between_revs, log_avg_abs_bytes_diff,
                              anon_share, blocked_share, log_avg_editor_exp, bot_share
  * GraphFrames / ağ sinyali: max_pagerank, avg_pagerank, n_graph_editors, n_communities, max_out_degree
                              (data/parquet/graph/node_features_ml varsa otomatik eklenir)

Sızıntı önlemi:
  * Öznitelikler yalnızca t günü ve öncesinden hesaplanır (rangeBetween(-k, 0)).
  * Etiket t+1 gününden gelir.
  * Eğitim/test ZAMANA göre ayrılır (eğitim: gün < kesim, test: gün > kesim; kesim günü atlanır).
  * Graf özellikleri için `07_graph.py --end-date <kesim_tarihi>` ile çalıştırılması önerilir.

Metrikler: PR-AUC, precision@k, recall@k, lift@k (accuracy KULLANMIYORUZ).
Çıktı: results/ml_results.csv
"""
import argparse
import csv
import os

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import array_to_vector, vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

import common as C

EPOCH = "1970-01-01"


def build_table(spark, use_graph=True):
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    rev = C.add_ukey(rev, rev.columns).filter("ukey IS NOT NULL")
    bot = C.is_bot_expr(rev.columns)
    blocked = C.has_prior_block_expr(rev.columns)

    is_anon_expr = F.col("event_user_id").isNull()
    if "event_user_is_anonymous" in rev.columns:
        is_anon_expr = is_anon_expr | F.coalesce(F.col("event_user_is_anonymous"), F.lit(False))
    if "event_user_is_temporary" in rev.columns:
        is_anon_expr = is_anon_expr | F.coalesce(F.col("event_user_is_temporary"), F.lit(False))

    rev = (
        rev.withColumn("day_num", F.datediff(F.to_date("event_timestamp"), F.lit(EPOCH)))
        .withColumn("is_bot_int", bot.cast("int"))
        .withColumn("is_anon_int", is_anon_expr.cast("int"))
        .withColumn("is_blocked_int", blocked.cast("int"))
        .withColumn("abs_bdiff", F.abs(F.coalesce(F.col("revision_text_bytes_diff"), F.lit(0))).cast("double"))
    )

    # Opsiyonel sütunlar (sentetik testte yoksa güvenli varsayılan)
    if "page_seconds_since_previous_revision" in rev.columns:
        rev = rev.withColumn("sec_prev", F.col("page_seconds_since_previous_revision").cast("double"))
    else:
        w_p = Window.partitionBy("page_id").orderBy(F.col("event_timestamp").cast("long"))
        rev = rev.withColumn(
            "sec_prev",
            (F.col("event_timestamp").cast("long") - F.lag(F.col("event_timestamp").cast("long")).over(w_p)).cast("double"),
        )

    if "event_user_revision_count" in rev.columns:
        rev = rev.withColumn("user_exp", F.coalesce(F.col("event_user_revision_count"), F.lit(0)).cast("double"))
    else:
        rev = rev.withColumn("user_exp", F.lit(0.0))

    # Opsiyonel GraphFrames / NetworkX düğüm özellikleri
    graph_path = C.path("parquet", "graph", "node_features_ml")
    has_graph = False
    if use_graph and os.path.exists(graph_path):
        gf = spark.read.parquet(graph_path).select(
            "ukey", "pagerank", "alliance_community", "out_degree"
        )
        rev = rev.join(F.broadcast(gf), "ukey", "left")
        has_graph = True
    else:
        rev = (
            rev.withColumn("pagerank", F.lit(None).cast("double"))
            .withColumn("alliance_community", F.lit(None).cast("long"))
            .withColumn("out_degree", F.lit(0.0))
        )

    edits = rev.groupBy("page_id", "day_num").agg(
        F.count("*").alias("n_edits"),
        F.countDistinct("ukey").alias("n_editors"),
        F.avg("is_bot_int").alias("bot_share"),
        F.avg("is_anon_int").alias("anon_share"),
        F.avg("is_blocked_int").alias("blocked_share"),
        F.sum("abs_bdiff").alias("abs_bytes"),
        F.avg("abs_bdiff").alias("avg_abs_bytes_diff"),
        F.avg("sec_prev").alias("avg_sec_between_revs"),
        F.min("sec_prev").alias("min_sec_between_revs"),
        F.avg("user_exp").alias("avg_editor_exp"),
        F.max(F.coalesce("pagerank", F.lit(0.0))).alias("max_pagerank"),
        F.avg(F.coalesce("pagerank", F.lit(0.0))).alias("avg_pagerank"),
        F.sum(F.when(F.col("pagerank").isNotNull(), 1).otherwise(0)).alias("n_graph_editors"),
        F.countDistinct("alliance_community").alias("n_communities"),
        F.max(F.coalesce("out_degree", F.lit(0.0))).alias("max_out_degree"),
    )

    rv = spark.read.parquet(C.path("parquet", "reverts"))
    rv = rv.filter(~F.col("reverter_is_bot") & ~F.col("reverted_is_bot"))
    rv = rv.withColumn("day_num", F.datediff(F.to_date("revert_ts"), F.lit(EPOCH)))
    reverts = rv.groupBy("page_id", "day_num").agg(
        F.count("*").alias("n_reverts"),
        F.countDistinct("reverter").alias("n_reverters"),
    )

    cd = spark.read.parquet(C.path("parquet", "conflict_page_days"))
    conflict = (
        cd.withColumn("day_num", F.datediff("day", F.lit(EPOCH)))
        .select("page_id", "day_num")
        .distinct()
        .withColumn("conflict", F.lit(1))
    )

    grid = (
        edits.join(reverts, ["page_id", "day_num"], "left")
        .join(conflict, ["page_id", "day_num"], "left")
        .fillna(
            {
                "n_reverts": 0,
                "n_reverters": 0,
                "conflict": 0,
                "avg_sec_between_revs": 86400.0,
                "min_sec_between_revs": 86400.0,
                "avg_abs_bytes_diff": 0.0,
                "blocked_share": 0.0,
                "avg_editor_exp": 0.0,
                "max_pagerank": 0.0,
                "avg_pagerank": 0.0,
                "n_graph_editors": 0,
                "n_communities": 0,
                "max_out_degree": 0.0,
            }
        )
    )

    def roll(col, lo, hi, fn=F.sum):
        w = Window.partitionBy("page_id").orderBy("day_num").rangeBetween(lo, hi)
        return fn(col).over(w)

    grid = (
        grid.withColumn("edits_3", roll("n_edits", -2, 0))
        .withColumn("edits_7", roll("n_edits", -6, 0))
        .withColumn("reverts_3", roll("n_reverts", -2, 0))
        .withColumn("reverts_7", roll("n_reverts", -6, 0))
        .withColumn("conflict_7", roll("conflict", -6, 0))
        .withColumn("conflict_14", roll("conflict", -13, 0))
        .withColumn("prev_avg_edits", roll("n_edits", -7, -1, F.avg))
        .withColumn("edit_growth", F.col("n_edits") / (F.coalesce("prev_avg_edits", F.lit(0.0)) + 1.0))
        .withColumn("revert_share", F.col("n_reverts") / F.greatest(F.col("n_edits"), F.lit(1)))
        .withColumn("reverts_per_editor", F.col("n_reverts") / F.greatest(F.col("n_editors"), F.lit(1)))
        .withColumn("revert_growth", F.col("n_reverts") / (F.col("reverts_7") / F.lit(7.0) + F.lit(0.1)))
        .withColumn("log_avg_sec_between_revs", F.log1p(F.greatest(F.col("avg_sec_between_revs"), F.lit(0.0))))
        .withColumn("log_min_sec_between_revs", F.log1p(F.greatest(F.col("min_sec_between_revs"), F.lit(0.0))))
        .withColumn("log_avg_abs_bytes_diff", F.log1p(F.greatest(F.col("avg_abs_bytes_diff"), F.lit(0.0))))
        .withColumn("log_avg_editor_exp", F.log1p(F.greatest(F.col("avg_editor_exp"), F.lit(0.0))))
        .drop("prev_avg_edits")
    )

    nxt = conflict.select(
        "page_id", (F.col("day_num") - 1).alias("day_num"), F.col("conflict").alias("label")
    )
    grid = grid.join(nxt, ["page_id", "day_num"], "left").fillna(0, ["label"])
    return grid, has_graph


def evaluate(df, score_col, name, k_list, base_rate, rows, mode, raw_vec_col=None):
    # Spark 3.5 BinaryClassificationEvaluator VectorUDT bekler: raw_vec_col yoksa 2'li vektör üret
    if raw_vec_col is not None:
        eval_df = df
        ev_col = raw_vec_col
    else:
        eval_df = df.withColumn(
            "_eval_vec",
            array_to_vector(F.array(-F.col(score_col).cast("double"), F.col(score_col).cast("double"))),
        )
        ev_col = "_eval_vec"

    ev = BinaryClassificationEvaluator(rawPredictionCol=ev_col, labelCol="label", metricName="areaUnderPR")
    pr = ev.evaluate(eval_df)
    n_pos = df.filter("label = 1").count()
    out = {"model": name, "pr_auc": round(pr, 4)}
    for k in k_list:
        top = df.orderBy(F.desc(score_col)).limit(k)
        hits = top.filter("label = 1").count()
        p = hits / float(k)
        out[f"P@{k}"] = round(p, 4)
        out[f"R@{k}"] = round(hits / n_pos, 4) if n_pos else 0.0
        out[f"lift@{k}"] = round(p / base_rate, 2) if base_rate else 0.0
    print(out)
    rows.append(dict(out, mode=mode))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["all", "onset"], default="all")
    ap.add_argument("--min-reverts7", type=int, default=1, help="aday filtresi: son 7 günde en az bu kadar revert")
    ap.add_argument(
        "--warmup",
        type=int,
        default=14,
        help="verinin ilk N günü atılır: geçmiş öznitelikleri (conflict_14 vb.) bu günlerde eksik/yanlış",
    )
    ap.add_argument("--train-frac", type=float, default=0.7)
    ap.add_argument("--k", type=int, nargs="+", default=[50, 200])
    ap.add_argument("--trees", type=int, default=80)
    ap.add_argument("--no-graph", action="store_true", help="GraphFrames / graf özelliklerini dahil etme")
    a = ap.parse_args()

    spark = C.get_spark("08_ml")
    grid, has_graph = build_table(spark, use_graph=not a.no_graph)
    mx = grid.agg(F.max("day_num")).first()[0]
    mn = grid.agg(F.min("day_num")).first()[0]
    grid = grid.filter(F.col("day_num") < mx)  # son günün etiketi gözlenemez
    cand = grid.filter((F.col("reverts_7") >= a.min_reverts7) & (F.col("day_num") >= mn + a.warmup))
    if a.mode == "onset":
        cand = cand.filter("conflict_14 = 0")

    cut = mn + int((mx - mn) * a.train_frac)
    cut_date = spark.range(1).select(F.date_add(F.lit(EPOCH), int(cut))).first()[0]
    train = cand.filter(F.col("day_num") < cut).cache()
    test = cand.filter(F.col("day_num") > cut).cache()
    ntr, nte = train.count(), test.count()
    ptr, pte = train.filter("label=1").count(), test.filter("label=1").count()
    base = pte / float(nte) if nte else 0.0
    print(
        f"mod={a.mode} | kesim={cut_date} | graf_ozellikleri={has_graph} | "
        f"eğitim: {ntr} ({ptr} poz) | test: {nte} ({pte} poz) | taban oran: {base:.4f}"
    )
    if ptr < 5 or pte < 5:
        print("!! UYARI: çok az pozitif örnek. Daha uzun dönem (3-6 ay) kullanın ya da --min-reverts7'yi düşürün.")
        if ptr == 0 or pte == 0:
            return

    feats = [
        "n_edits",
        "n_editors",
        "bot_share",
        "anon_share",
        "blocked_share",
        "abs_bytes",
        "log_avg_abs_bytes_diff",
        "log_avg_sec_between_revs",
        "log_min_sec_between_revs",
        "log_avg_editor_exp",
        "n_reverts",
        "n_reverters",
        "edits_3",
        "edits_7",
        "reverts_3",
        "reverts_7",
        "edit_growth",
        "revert_share",
        "reverts_per_editor",
        "revert_growth",
    ]
    if has_graph:
        feats += ["max_pagerank", "avg_pagerank", "n_graph_editors", "n_communities", "max_out_degree"]
    if a.mode == "all":
        feats += ["conflict", "conflict_7", "conflict_14"]  # onset modunda hepsi 0 -> kullanılmaz

    wpos = (ntr - ptr) / float(max(ptr, 1))
    train = train.withColumn("w", F.when(F.col("label") == 1, F.lit(wpos)).otherwise(F.lit(1.0))).cache()
    asm = VectorAssembler(inputCols=feats, outputCol="raw", handleInvalid="keep")
    sc = StandardScaler(inputCol="raw", outputCol="features", withMean=False, withStd=True)
    lr = Pipeline(stages=[asm, sc, LogisticRegression(labelCol="label", weightCol="w", maxIter=60, regParam=0.01)])
    rf = Pipeline(
        stages=[
            asm,
            RandomForestClassifier(
                labelCol="label", featuresCol="raw", weightCol="w", numTrees=a.trees, maxDepth=8, seed=7
            ),
        ]
    )

    rows = []
    for name, pipe in (("logreg", lr), ("random_forest", rf)):
        model = pipe.fit(train)
        pred = model.transform(test).withColumn("score", vector_to_array("probability")[1])
        evaluate(pred, "score", name, a.k, base, rows, a.mode, raw_vec_col="probability")
        if name == "random_forest":
            imp = model.stages[-1].featureImportances.toArray()
            top = sorted(zip(feats, imp), key=lambda x: -x[1])[:8]
            print("RF en önemli öznitelikler:", [(f, round(float(v), 3)) for f, v in top])

    # Baseline'lar
    t2 = test.withColumn("s_reverts3", F.col("reverts_3").cast("double"))
    evaluate(t2, "s_reverts3", "baseline_reverts3_score", a.k, base, rows, a.mode)
    rule = t2.withColumn("s_rule", (F.col("reverts_3") > 3).cast("double"))
    evaluate(rule, "s_rule", "baseline_rule_>3_reverts_in_3d", a.k, base, rows, a.mode)
    if a.mode == "all":
        t3 = test.withColumn("s_persist", F.col("conflict").cast("double"))
        evaluate(t3, "s_persist", "baseline_persist(conflict_today)", a.k, base, rows, a.mode)
    rows.append({"model": "random(taban oran)", "pr_auc": round(base, 4), "mode": a.mode})

    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    p = os.path.join(C.RESULTS_DIR, "ml_results.csv")
    cols = ["mode", "model", "pr_auc"] + [f"{m}@{k}" for k in a.k for m in ("P", "R", "lift")]
    new = not os.path.exists(p)
    with open(p, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerows(rows)
    print("yazıldı:", p)


if __name__ == "__main__":
    main()
