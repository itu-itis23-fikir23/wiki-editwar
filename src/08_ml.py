"""Edit war tahmini (MLlib) ve kural baseline'ıyla karşılaştırma.

Soru: Bir sayfada, t günü sonundaki bilgiye bakarak t+1 gününde edit war (conflict page-day) olur mu?

Kullanım:
  LOCAL=1 python src/08_ml.py --mode all     # tüm aday sayfalar (baseline'lar güçlü çıkabilir)
  LOCAL=1 python src/08_ml.py --mode onset   # sadece son 14 gündür sakin sayfalar: 'YENİ edit war başlar mı?'

Sızıntı önlemi:
  * Öznitelikler yalnızca t günü ve öncesinden hesaplanır (pencere: rangeBetween(-k, 0)).
  * Etiket t+1 gününden gelir.
  * Eğitim/test ZAMANA göre ayrılır (eğitim: gün < kesim, test: gün > kesim; kesim günü atlanır).
Baseline'lar: 'persist' (bugün edit war varsa yarın da var; sadece --mode all), 'rule3'
  (son 3 günde >3 revert), 'reverts3' (sıralama için son 3 gün revert sayısı), rastgele (taban oran).
Metrikler: PR-AUC, precision@k, recall@k, lift@k (accuracy KULLANMIYORUZ: sınıflar çok dengesiz).
Çıktı: results/ml_results.csv
"""
import argparse
import csv
import os

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

import common as C

EPOCH = "1970-01-01"


def build_table(spark):
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    rev = C.add_ukey(rev, rev.columns).filter("ukey IS NOT NULL")
    bot = C.is_bot_expr() if "event_user_is_bot_by" in rev.columns else F.lit(False)
    rev = (rev.withColumn("day_num", F.datediff(F.to_date("event_timestamp"), F.lit(EPOCH)))
              .withColumn("is_bot", bot.cast("int"))
              .withColumn("is_anon", F.col("event_user_id").isNull().cast("int")))
    edits = (rev.groupBy("page_id", "day_num")
                .agg(F.count("*").alias("n_edits"),
                     F.countDistinct("ukey").alias("n_editors"),
                     F.avg("is_bot").alias("bot_share"),
                     F.avg("is_anon").alias("anon_share"),
                     F.sum(F.abs(F.coalesce("revision_text_bytes_diff", F.lit(0)))).alias("abs_bytes")))
    rv = spark.read.parquet(C.path("parquet", "reverts"))
    rv = rv.filter(~F.col("reverter_is_bot") & ~F.col("reverted_is_bot"))
    rv = rv.withColumn("day_num", F.datediff(F.to_date("revert_ts"), F.lit(EPOCH)))
    reverts = rv.groupBy("page_id", "day_num").agg(F.count("*").alias("n_reverts"),
                                                    F.countDistinct("reverter").alias("n_reverters"))
    cd = spark.read.parquet(C.path("parquet", "conflict_page_days"))
    conflict = (cd.withColumn("day_num", F.datediff("day", F.lit(EPOCH)))
                  .select("page_id", "day_num").distinct().withColumn("conflict", F.lit(1)))

    grid = (edits.join(reverts, ["page_id", "day_num"], "left")
                 .join(conflict, ["page_id", "day_num"], "left")
                 .fillna(0, ["n_reverts", "n_reverters", "conflict"]))

    def roll(col, lo, hi, fn=F.sum):
        w = Window.partitionBy("page_id").orderBy("day_num").rangeBetween(lo, hi)
        return fn(col).over(w)

    grid = (grid.withColumn("edits_3", roll("n_edits", -2, 0))
                .withColumn("edits_7", roll("n_edits", -6, 0))
                .withColumn("reverts_3", roll("n_reverts", -2, 0))
                .withColumn("reverts_7", roll("n_reverts", -6, 0))
                .withColumn("conflict_7", roll("conflict", -6, 0))
                .withColumn("conflict_14", roll("conflict", -13, 0))
                .withColumn("prev_avg_edits", roll("n_edits", -7, -1, F.avg))
                .withColumn("edit_growth", F.col("n_edits") / (F.coalesce("prev_avg_edits", F.lit(0.0)) + 1.0))
                .drop("prev_avg_edits"))

    nxt = conflict.select("page_id", (F.col("day_num") - 1).alias("day_num"), F.col("conflict").alias("label"))
    grid = grid.join(nxt, ["page_id", "day_num"], "left").fillna(0, ["label"])
    return grid


def evaluate(df, score_col, name, k_list, base_rate, rows, mode):
    ev = BinaryClassificationEvaluator(rawPredictionCol=score_col, labelCol="label", metricName="areaUnderPR")
    pr = ev.evaluate(df)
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
    ap.add_argument("--warmup", type=int, default=14,
                    help="verinin ilk N günü atılır: geçmiş öznitelikleri (conflict_14 vb.) bu günlerde eksik/yanlış")
    ap.add_argument("--train-frac", type=float, default=0.7)
    ap.add_argument("--k", type=int, nargs="+", default=[50, 200])
    ap.add_argument("--trees", type=int, default=60)
    a = ap.parse_args()

    spark = C.get_spark("08_ml")
    grid = build_table(spark)
    mx = grid.agg(F.max("day_num")).first()[0]
    mn = grid.agg(F.min("day_num")).first()[0]
    grid = grid.filter(F.col("day_num") < mx)  # son günün etiketi gözlenemez
    cand = grid.filter((F.col("reverts_7") >= a.min_reverts7) & (F.col("day_num") >= mn + a.warmup))
    if a.mode == "onset":
        cand = cand.filter("conflict_14 = 0")
    cut = mn + int((mx - mn) * a.train_frac)
    train = cand.filter(F.col("day_num") < cut)
    test = cand.filter(F.col("day_num") > cut).cache()
    ntr, nte = train.count(), test.count()
    ptr, pte = train.filter("label=1").count(), test.filter("label=1").count()
    base = pte / float(nte) if nte else 0.0
    print(f"mod={a.mode} | eğitim: {ntr} satır ({ptr} pozitif) | test: {nte} satır ({pte} pozitif) | test taban oranı: {base:.4f}")
    if ptr < 10 or pte < 10:
        print("!! UYARI: çok az pozitif örnek. Daha uzun dönem (3-6 ay) kullanın ya da --min-reverts7'yi düşürün.")
        if ptr == 0 or pte == 0:
            return

    feats = ["n_edits", "n_editors", "bot_share", "anon_share", "abs_bytes", "n_reverts", "n_reverters",
             "edits_3", "edits_7", "reverts_3", "reverts_7", "edit_growth"]
    if a.mode == "all":
        feats += ["conflict", "conflict_7", "conflict_14"]  # onset modunda hepsi 0 -> kullanılmaz
    wpos = (ntr - ptr) / float(max(ptr, 1))
    train = train.withColumn("w", F.when(F.col("label") == 1, F.lit(wpos)).otherwise(F.lit(1.0)))
    asm = VectorAssembler(inputCols=feats, outputCol="raw", handleInvalid="keep")
    sc = StandardScaler(inputCol="raw", outputCol="features", withMean=False, withStd=True)
    lr = Pipeline(stages=[asm, sc, LogisticRegression(labelCol="label", weightCol="w", maxIter=50)])
    rf = Pipeline(stages=[asm, RandomForestClassifier(labelCol="label", featuresCol="raw", weightCol="w",
                                                     numTrees=a.trees, maxDepth=8, seed=7)])
    rows = []
    for name, pipe in (("logreg", lr), ("random_forest", rf)):
        model = pipe.fit(train)
        pred = model.transform(test).withColumn("score", vector_to_array("probability")[1])
        evaluate(pred, "score", name, a.k, base, rows, a.mode)
        if name == "random_forest":
            imp = model.stages[-1].featureImportances.toArray()
            top = sorted(zip(feats, imp), key=lambda x: -x[1])[:6]
            print("RF en önemli öznitelikler:", [(f, round(float(v), 3)) for f, v in top])
    # baseline'lar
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
