"""Soru 2 - Tırmanma (erken uyarı): ilk karşılıklı revert edit war'a dönüşecek mi?

Tetik anı (T): bir revert zincirinde (v2 epizotu: vandalizm hariç, 24 saatlik zincir) bir kullanıcının
ilk kez hem geri alıp hem geri alındığı an, yani "A, B'yi geri aldı; B de A'yı geri aldı".
Etiket: aynı zincir T'den sonraki 24 saat içinde v2 edit war'ı olarak ilan edildi mi
(bir kullanıcı 2. kez geri alıp 2. kez geri alındı mı)?

Bütün öznitelikler T anına kadar bilinen bilgilerden ve SADECE revert akışından + kullanıcı/sayfa
meta verisinden hesaplanır; yani aynısı Kafka akışında (05/06) gerçek zamanlı hesaplanabilir.
  * Zincir şu ana kadar  : revert sayısı, kişi sayısı, zincirin yaşı (saat), tetik revert'inin hızı
  * Tetik revert'i       : geri alan / geri alınan kişinin deneyimi (düzenleme sayısı, hesap yaşı),
                           geçici hesap mı, yetkileri (extendedconfirmed, rollbacker, sysop),
                           kullanılan araç (undo, rollback, Twinkle, manuel), özette tartışma/kaynak/BLP/POV
                           geçiyor mu, özet uzunluğu, geri alınan düzenlemenin boyutu, saat, haftanın günü
  * Sayfa geçmişi        : son 7 / 30 günde sayfadaki revert'ler, son 90 günde sayfadaki edit war'lar
  * Kişi geçmişi         : iki tarafın son 90 günde karıştığı edit war sayısı (en büyüğü, toplamı)

Değerlendirme (08b ile aynı mantık): son --folds ayın her biri ayrı test, her ay için model sadece
önceki tetiklerle eğitilir (24 saatlik etiket ufku nedeniyle test başından önceki son gün atlanır).
Modeller: lojistik regresyon, random forest, gradient boosted trees (Spark MLlib).
Baseline'lar: zincirdeki revert sayısı, sayfanın son 90 gündeki savaş sayısı, kişilerin savaş geçmişi.
Metrikler: AP (PR-AUC), ROC-AUC, en riskli %5 / %10 içinde precision ve recall; sayfa-bootstrap %95 GA.
Eğitim süreci de basılır: LR'nin iterasyon başına kaybı, GBT'nin ağaç sayısına göre test log-loss'u,
RF'nin öznitelik önemleri.

Kullanım:
  LOCAL=1 DATA_DIR=runs/1y python src/13_escalation.py [--folds 4] [--horizon-hours 24]
Girdi : parquet/revert_episodes_v2, parquet/v2_actions (04b), parquet/reverts_enriched (04a)
Çıktı : results/escalation_eval.csv, results/escalation_importance.csv
"""
import argparse
import csv
import datetime as dt
import math
import os

import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

import common as C

DAY = 86400


def build(spark, horizon_h):
    ep = spark.read.parquet(C.path("parquet", "revert_episodes_v2"))
    act = spark.read.parquet(C.path("parquet", "v2_actions")).withColumn("ts", F.col("revert_ts").cast("long"))
    re = spark.read.parquet(C.path("parquet", "reverts_enriched"))

    trig = (ep.filter(F.col("mut_ts").isNotNull())
            .select("page_id", "ep", "page_title", F.col("start").cast("long").alias("start_l"),
                    F.col("mut_ts").cast("long").alias("T"), F.col("esc_ts").cast("long").alias("E"))
            .withColumn("label", (F.col("E").isNotNull() & (F.col("E") > F.col("T"))
                                  & (F.col("E") <= F.col("T") + int(horizon_h * 3600))).cast("int")))

    # zincir şu ana kadar (ts <= T)
    so_far = (act.join(trig.select("page_id", "ep", "T"), ["page_id", "ep"])
              .filter(F.col("ts") <= F.col("T")))
    users = (so_far.select("page_id", "ep", F.col("reverter").alias("u"))
             .union(so_far.select("page_id", "ep", F.col("reverted").alias("u"))).distinct()
             .groupBy("page_id", "ep").agg(F.count("*").alias("n_users_sofar")))
    agg = so_far.groupBy("page_id", "ep").agg(F.countDistinct("reverting_rev").alias("n_reverts_sofar"))
    # tetik revert'i: T anındaki işlem (birden fazlaysa en büyük revizyon)
    wt = Window.partitionBy("page_id", "ep").orderBy(F.desc("reverting_rev"))
    tr = (so_far.filter(F.col("ts") == F.col("T")).withColumn("r", F.row_number().over(wt)).filter("r = 1")
          .select("page_id", "ep", "reverting_rev", "reverted"))
    rcols = ["reverting_rev", "reverted", "secs_to_revert", "rr_temp", "rd_temp", "rr_revcount", "rd_revcount",
             "rr_age_days", "rd_age_days", "rr_groups", "rr_tags", "rr_comment", "rd_bytes_diff", "reverter"]
    rr = re.select(*[c for c in rcols if c in re.columns]).dropDuplicates(["reverting_rev", "reverted"])
    tr = tr.join(rr, ["reverting_rev", "reverted"], "left")

    t = trig.join(agg, ["page_id", "ep"], "left").join(users, ["page_id", "ep"], "left").join(tr, ["page_id", "ep"], "left")

    # sayfa geçmişi: bot dışı revert'ler (vandalizm dahil, ham aktivite) ve önceki savaşlar
    pr = (re.filter(~F.col("reverter_is_bot")).select("page_id", F.col("revert_ts").cast("long").alias("pts"))
          .dropDuplicates())
    ph = (t.select("page_id", "ep", "T").join(pr, "page_id")
          .filter((F.col("pts") < F.col("T")) & (F.col("pts") >= F.col("T") - 30 * DAY))
          .groupBy("page_id", "ep").agg(F.count("*").alias("page_reverts_30d"),
                                        F.sum((F.col("pts") >= F.col("T") - 7 * DAY).cast("int")).alias("page_reverts_7d")))
    wars = ep.filter(F.col("esc_ts").isNotNull()).select("page_id", F.col("ep").alias("wep"),
                                                       F.col("esc_ts").cast("long").alias("wE"))
    pw = (t.select("page_id", "ep", "T").join(wars, "page_id")
          .filter((F.col("wE") < F.col("T")) & (F.col("wE") >= F.col("T") - 90 * DAY))
          .groupBy("page_id", "ep").agg(F.count("*").alias("page_wars_90d")))
    # kişi geçmişi: iki tarafın son 90 günde ilan edilmiş savaşlara katılımı
    wpart = (act.join(wars.withColumnRenamed("wep", "ep"), ["page_id", "ep"])
             .select("page_id", "ep", "wE", F.col("reverter").alias("u"))
             .union(act.join(wars.withColumnRenamed("wep", "ep"), ["page_id", "ep"])
                    .select("page_id", "ep", "wE", F.col("reverted").alias("u"))).distinct()
             .withColumnRenamed("page_id", "wp").withColumnRenamed("ep", "wep"))
    side = (t.select("page_id", "ep", "T", F.col("reverter").alias("u"))
            .union(t.select("page_id", "ep", "T", F.col("reverted").alias("u"))))
    uw = (side.join(wpart, "u").filter((F.col("wE") < F.col("T")) & (F.col("wE") >= F.col("T") - 90 * DAY))
          .groupBy("page_id", "ep", "u").agg(F.countDistinct("wp", "wep").alias("n"))
          .groupBy("page_id", "ep").agg(F.max("n").alias("user_wars_90d_max"), F.sum("n").alias("user_wars_90d_sum")))

    t = (t.join(ph, ["page_id", "ep"], "left").join(pw, ["page_id", "ep"], "left").join(uw, ["page_id", "ep"], "left")
         .fillna(0, ["page_reverts_30d", "page_reverts_7d", "page_wars_90d", "user_wars_90d_max", "user_wars_90d_sum"]))

    tags = F.coalesce(F.col("rr_tags"), F.lit(""))
    com = F.coalesce(F.col("rr_comment"), F.lit(""))
    grp = F.coalesce(F.col("rr_groups"), F.lit(""))
    lg = lambda c: F.log1p(F.greatest(F.coalesce(F.col(c).cast("double"), F.lit(0.0)), F.lit(0.0)))
    t = (t.withColumn("dur_sofar_h", (F.col("T") - F.col("start_l")) / 3600.0)
         .withColumn("log_secs_to_revert", lg("secs_to_revert"))
         .withColumn("log_rr_revcount", lg("rr_revcount")).withColumn("log_rd_revcount", lg("rd_revcount"))
         .withColumn("log_rr_age", lg("rr_age_days")).withColumn("log_rd_age", lg("rd_age_days"))
         .withColumn("rr_temp_i", F.coalesce(F.col("rr_temp").cast("int"), F.lit(0)))
         .withColumn("rd_temp_i", F.coalesce(F.col("rd_temp").cast("int"), F.lit(0)))
         .withColumn("rr_extconf", grp.contains("extendedconfirmed").cast("int"))
         .withColumn("rr_rollbacker", grp.contains("rollbacker").cast("int"))
         .withColumn("rr_sysop", grp.contains("sysop").cast("int"))
         .withColumn("tool_undo", tags.contains("mw-undo").cast("int"))
         .withColumn("tool_rollback", tags.contains("mw-rollback").cast("int"))
         .withColumn("tool_twinkle", tags.contains("twinkle").cast("int"))
         .withColumn("tool_manual", tags.contains("mw-manual-revert").cast("int"))
         .withColumn("com_talk", com.rlike(r"(?i)talk|discuss|consensus|\bTP\b|\bRFC\b").cast("int"))
         .withColumn("com_source", com.rlike(r"(?i)source|cite|citation|reliable|\bRS\b|unsourced|verif").cast("int"))
         .withColumn("com_blp", com.rlike(r"(?i)\bBLP\b|living person").cast("int"))
         .withColumn("com_pov", com.rlike(r"(?i)\bN?POV\b|neutral|bias|propaganda").cast("int"))
         .withColumn("com_len", F.length(com).cast("double"))
         .withColumn("log_abs_bytes", F.log1p(F.abs(F.coalesce(F.col("rd_bytes_diff").cast("double"), F.lit(0.0)))))
         .withColumn("hour", F.hour(F.col("T").cast("timestamp")).cast("double"))
         .withColumn("dow", F.dayofweek(F.col("T").cast("timestamp")).cast("double"))
         .withColumn("log_page_reverts_7d", F.log1p("page_reverts_7d"))
         .withColumn("log_page_reverts_30d", F.log1p("page_reverts_30d"))
         .withColumn("day_num", F.floor(F.col("T") / DAY).cast("int")))
    return t


FEATS = ["n_reverts_sofar", "n_users_sofar", "dur_sofar_h", "log_secs_to_revert",
         "log_rr_revcount", "log_rd_revcount", "log_rr_age", "log_rd_age", "rr_temp_i", "rd_temp_i",
         "rr_extconf", "rr_rollbacker", "rr_sysop", "tool_undo", "tool_rollback", "tool_twinkle", "tool_manual",
         "com_talk", "com_source", "com_blp", "com_pov", "com_len", "log_abs_bytes", "hour", "dow",
         "log_page_reverts_7d", "log_page_reverts_30d", "page_wars_90d", "user_wars_90d_max", "user_wars_90d_sum"]
BASELINES = {"zincirdeki_revert_sayisi": "n_reverts_sofar", "sayfanin_savas_gecmisi_90g": "page_wars_90d",
             "kisilerin_savas_gecmisi_90g": "user_wars_90d_sum"}


def ap_score(y, s, rng=None):
    """Average precision; eşit skorlar rastgele (sabit tohumlu) sıralanır."""
    if rng is None:
        rng = np.random.default_rng(0)
    o = np.lexsort((rng.random(len(s)), -s))
    y = y[o]
    tp = np.cumsum(y)
    if tp[-1] == 0:
        return float("nan")
    prec = tp / np.arange(1, len(y) + 1)
    return float((prec * y).sum() / tp[-1])


def roc_auc(y, s):
    r = pd.Series(s).rank(method="average").values
    n1 = y.sum(); n0 = len(y) - n1
    return float((r[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)) if n1 and n0 else float("nan")


def top_frac(y, s, frac, rng):
    k = max(1, int(round(len(s) * frac)))
    o = np.lexsort((rng.random(len(s)), -s))[:k]
    return float(y[o].mean()), float(y[o].sum() / max(y.sum(), 1))


def dn_(s):
    return (dt.date.fromisoformat(s) - dt.date(1970, 1, 1)).days


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--folds", type=int, default=4)
    ap.add_argument("--horizon-hours", type=float, default=24)
    ap.add_argument("--trees", type=int, default=100)
    ap.add_argument("--gbt-iter", type=int, default=60)
    ap.add_argument("--boot", type=int, default=300)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--save-model", default=None,
                    help="GBT'yi --train-until öncesindeki tüm tetiklerle eğitip bu klasöre kaydet (06b akışı için)")
    ap.add_argument("--train-until", default=None, help="YYYY-MM-DD: bu tarihten önceki tetiklerle eğit")
    ap.add_argument("--skip-eval", action="store_true", help="sadece tabloyu kur / modeli kaydet")
    a = ap.parse_args()

    spark = C.get_spark("13_escalation")
    with C.Timer() as tb:
        t = build(spark, a.horizon_hours)
        t.select("page_id", "ep", "page_title", "day_num", "label", *FEATS).write.mode("overwrite").parquet(
            C.path("parquet", "escalation_table"))
    t = spark.read.parquet(C.path("parquet", "escalation_table")).cache()
    n, pos = t.count(), t.filter("label = 1").count()
    print(f"tetik (ilk karşılıklı revert): {n} | {a.horizon_hours:g} saat içinde edit war'a dönüşen: {pos} "
          f"({100.0 * pos / max(n, 1):.1f}%) | tablo {tb.seconds:.1f}s")
    C.log_bench("escalation_table", os.environ.get("MODE_LABEL", "spark-local"), os.environ.get("SIZE_LABEL", "1month"), tb.seconds)

    if a.save_model:
        cut = dn_(a.train_until) if a.train_until else t.agg(F.max("day_num")).first()[0] + 1
        tr = t.filter(F.col("day_num") < cut - int(math.ceil(a.horizon_hours / 24.0)))
        ntr, ptr = tr.count(), tr.filter("label = 1").count()
        wpos = (ntr - ptr) / float(max(ptr, 1))
        asm_ = VectorAssembler(inputCols=FEATS, outputCol="raw", handleInvalid="keep")
        mdl = Pipeline(stages=[asm_, GBTClassifier(labelCol="label", featuresCol="raw", maxIter=a.gbt_iter,
                                                   maxDepth=5, stepSize=0.1, seed=a.seed)]).fit(tr)
        mdl.write().overwrite().save(a.save_model)
        print(f"model kaydedildi: {a.save_model} | eğitim: {ntr} tetik, {ptr} dönüşen (< {a.train_until})")
    if a.skip_eval:
        return

    mx = t.agg(F.max("day_num")).first()[0]
    last = mx - int(math.ceil(a.horizon_hours / 24.0))  # etiketi tam gözlenemeyen son gün(ler) atılır
    months = []
    d_last = dt.date(1970, 1, 1) + dt.timedelta(days=last)
    y, m = d_last.year, d_last.month
    for _ in range(a.folds):
        months.append((y, m))
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    months = months[::-1]
    dn = lambda d: (d - dt.date(1970, 1, 1)).days

    asm = VectorAssembler(inputCols=FEATS, outputCol="raw", handleInvalid="keep")
    sc = StandardScaler(inputCol="raw", outputCol="features", withMean=False, withStd=True)
    pooled, imp_rows = [], []
    rng = np.random.default_rng(a.seed)
    for i, (yy, mm) in enumerate(months):
        t0 = dn(dt.date(yy, mm, 1))
        t1 = min(dn(dt.date(yy + (mm == 12), mm % 12 + 1, 1)) - 1, last)
        train = t.filter(F.col("day_num") < t0 - int(math.ceil(a.horizon_hours / 24.0)))
        test = t.filter((F.col("day_num") >= t0) & (F.col("day_num") <= t1))
        ntr, ptr = train.count(), train.filter("label = 1").count()
        keys = test.select("page_id", "ep", "label", *BASELINES.values()).toPandas().sort_values(["page_id", "ep"]).reset_index(drop=True)
        print(f"\n[fold {i + 1}/{a.folds}] test: {yy}-{mm:02d} ({len(keys)} tetik, {int(keys.label.sum())} dönüşen, "
              f"taban {keys.label.mean():.3f}) | eğitim: {ntr} tetik, {ptr} dönüşen")
        if ptr < 20 or keys.label.sum() < 5:
            print("   !! çok az örnek, atlandı")
            continue
        wpos = (ntr - ptr) / float(max(ptr, 1))
        trw = train.withColumn("w", F.when(F.col("label") == 1, F.lit(wpos)).otherwise(F.lit(1.0))).cache()
        df = keys.copy()
        df["fold"] = i + 1
        models = {
            "logreg": Pipeline(stages=[asm, sc, LogisticRegression(labelCol="label", weightCol="w", maxIter=100, regParam=0.01)]),
            "random_forest": Pipeline(stages=[asm, RandomForestClassifier(labelCol="label", featuresCol="raw", weightCol="w",
                                                                          numTrees=a.trees, maxDepth=10, seed=a.seed)]),
            "gbt": Pipeline(stages=[asm, GBTClassifier(labelCol="label", featuresCol="raw", maxIter=a.gbt_iter,
                                                       maxDepth=5, stepSize=0.1, seed=a.seed)]),
        }
        for name, pipe in models.items():
            mdl = pipe.fit(trw)
            last_stage = mdl.stages[-1]
            p = (mdl.transform(test).select("page_id", "ep", vector_to_array("probability")[1].alias("s"))
                 .toPandas().sort_values(["page_id", "ep"]).reset_index(drop=True))
            assert (p.page_id.values == df.page_id.values).all() and (p.ep.values == df.ep.values).all()
            df[name] = p.s.values
            # eğitim süreci
            if name == "logreg":
                h = last_stage.summary.objectiveHistory
                pts = [0, 1, 2, 5, 10, 20, 50, len(h) - 1]
                print("   logreg kayıp (iterasyon: kayıp): " +
                      ", ".join(f"{j}: {h[j]:.4f}" for j in sorted(set(x for x in pts if x < len(h)))))
            if name == "gbt":
                try:
                    ll = last_stage.evaluateEachIteration(asm.transform(test))  # modelin kendi kaybı (lojistik)
                    marks = [9, 19, 29, 39, 49, 59, 79, 99]
                    print("   gbt test log-loss (ağaç: kayıp): " +
                          ", ".join(f"{j + 1}: {ll[j]:.4f}" for j in marks if j < len(ll)))
                except Exception as ex:
                    print("   gbt iterasyon eğrisi alınamadı:", ex)
            if name in ("random_forest", "gbt"):
                for f, v in zip(FEATS, last_stage.featureImportances.toArray()):
                    imp_rows.append({"fold": i + 1, "model": name, "feature": f, "importance": float(v)})
        trw.unpersist()
        for bname, col in BASELINES.items():
            df[bname] = df[col].astype(float)
        for name in list(models) + list(BASELINES):
            yv = df.label.values
            print(f"   {name:28s} AP={ap_score(yv, df[name].values, rng):.3f}  ROC-AUC={roc_auc(yv, df[name].values):.3f}")
        pooled.append(df)

    if not pooled:
        print("hiç kesim değerlendirilemedi")
        return
    P = pd.concat(pooled, ignore_index=True)
    yv = P.label.values
    names = ["logreg", "random_forest", "gbt"] + list(BASELINES)
    pages = P.page_id.values
    upages, inv = np.unique(pages, return_inverse=True)
    groups = [np.where(inv == g)[0] for g in range(len(upages))]
    print(f"\n=== TIRMANMA | havuzlanmış test: {len(P)} tetik, {int(yv.sum())} dönüşen, taban {yv.mean():.3f}, "
          f"{len(upages)} sayfa, bootstrap={a.boot} ===")
    print(f"{'model':28s} {'AP':>6s} {'AP %95 GA':>16s} {'ROC-AUC':>8s} {'P@%5':>6s} {'R@%5':>6s} {'P@%10':>6s} {'R@%10':>6s}")
    rows = []
    boots = {nm: [] for nm in names}
    for _ in range(a.boot):
        idx = np.concatenate([groups[g] for g in rng.integers(0, len(groups), len(groups))])
        for nm in names:
            boots[nm].append(ap_score(yv[idx], P[nm].values[idx], rng))
    for nm in names:
        s = P[nm].values
        apv, auc = ap_score(yv, s, rng), roc_auc(yv, s)
        lo, hi = np.nanpercentile(boots[nm], [2.5, 97.5])
        p5, r5 = top_frac(yv, s, 0.05, rng)
        p10, r10 = top_frac(yv, s, 0.10, rng)
        print(f"{nm:28s} {apv:6.3f}  [{lo:.3f}, {hi:.3f}] {auc:8.3f} {p5:6.3f} {r5:6.3f} {p10:6.3f} {r10:6.3f}")
        rows.append(dict(model=nm, ap=round(apv, 4), ap_lo=round(lo, 4), ap_hi=round(hi, 4), roc_auc=round(auc, 4),
                         p_at_5pct=round(p5, 4), r_at_5pct=round(r5, 4), p_at_10pct=round(p10, 4), r_at_10pct=round(r10, 4),
                         n=len(P), pos=int(yv.sum())))
    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    with open(os.path.join(C.RESULTS_DIR, "escalation_eval.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    imp = pd.DataFrame(imp_rows)
    if len(imp):
        imp.to_csv(os.path.join(C.RESULTS_DIR, "escalation_importance.csv"), index=False)
        print("\nEn önemli öznitelikler (kesimler ortalaması):")
        print(imp.groupby(["model", "feature"]).importance.mean().unstack(0).sort_values("gbt", ascending=False)
              .head(12).round(3).to_string())
    print("\nyazıldı:", os.path.join(C.RESULTS_DIR, "escalation_eval.csv"))


if __name__ == "__main__":
    main()
