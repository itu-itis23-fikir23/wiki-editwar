"""Edit war tahmini: rolling-origin değerlendirme + bootstrap güven aralıkları.

08_ml.py'yi DEĞİŞTİRMEZ. Onun build_table() fonksiyonunu kullanır (aynı öznitelikler, aynı etiket),
üstüne şunları ekler:

  1) Rolling-origin: eğitim penceresi genişler, her kesimde sonraki --test-days gün test edilir.
     Tek bir kesim yerine --folds adet kesim; test pencereleri birbirinden ayrık.
  2) Sayfa bazlı (cluster) bootstrap: aynı sayfanın günleri birlikte örneklenir.
     AP (average precision) ve lift@k için %95 güven aralığı; modeller arası FARK için de
     (aynı örneklem üzerinde eşleştirilmiş), böylece "RF persist'ten iyi mi?" sorusu cevaplanır.
  3) Eşit skorlarda rastgele (sabit tohumlu) sıralama: baseline'larda çok eşitlik var,
     Spark'ın limit(k)'sı eşitlikte keyfi seçer.
  4) Sızıntısız kullanıcı geçmişi öznitelikleri (--user-features): bir sayfa-günde düzenleme yapan
     (bot olmayan) editörlerin O GÜNDEN ÖNCE yaptığı revert sayısı (max, ortalama, payı).
     Tüm dönemin grafından hesaplanan PageRank'in aksine yalnızca geçmişe bakar.
     Graf (PageRank) öznitelikleri bu betikte KULLANILMAZ.

Not: Buradaki "AP", 08_ml.py'deki Spark areaUnderPR'dan küçük farklarla ayrışır (tanım farkı,
eşitlik çözümü). İki dosyanın PR-AUC değerlerini doğrudan karşılaştırmayın.

Kullanım:
  LOCAL=1 PYTHONPATH=src python src/08b_ml_eval.py --mode all
  LOCAL=1 PYTHONPATH=src python src/08b_ml_eval.py --mode onset
Çıktı: results/ml_eval.csv  (her çalıştırmada bu mod için yeniden yazılır, diğer modun satırları korunur)
"""
import argparse
import csv
import datetime as dt
import importlib.util
import os

import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

import common as C

EPOCH = "1970-01-01"

FEATS_BASE = [
    "n_edits", "n_editors", "bot_share", "anon_share", "blocked_share", "abs_bytes",
    "log_avg_abs_bytes_diff", "log_avg_sec_between_revs", "log_min_sec_between_revs",
    "log_avg_editor_exp", "n_reverts", "n_reverters", "edits_3", "edits_7", "reverts_3",
    "reverts_7", "edit_growth", "revert_share", "reverts_per_editor", "revert_growth",
]
FEATS_CONFLICT = ["conflict", "conflict_7", "conflict_14"]  # sadece --mode all
FEATS_USER = ["max_prior_rv", "avg_prior_rv", "share_prior_reverters"]


def day_str(n):
    return str(dt.date(1970, 1, 1) + dt.timedelta(days=int(n)))


def load_ml08():
    here = os.path.dirname(os.path.abspath(__file__))
    spec = importlib.util.spec_from_file_location("ml08", os.path.join(here, "08_ml.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def bot_expr(cols):
    try:
        return C.is_bot_expr(cols)
    except TypeError:
        return C.is_bot_expr()


def add_user_history(spark, grid):
    """Sayfa-gün başına: o gün düzenleme yapan editörlerin GÜNDEN ÖNCEKİ revert geçmişi."""
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    if "revision_is_identity_revert" not in rev.columns:
        print("uyarı: revision_is_identity_revert yok, kullanıcı geçmişi öznitelikleri atlandı")
        return grid, []
    rev = C.add_ukey(rev, rev.columns).filter("ukey IS NOT NULL")
    if "event_user_is_bot_by" in rev.columns:
        rev = rev.filter(~bot_expr(rev.columns))
    rev = (rev.withColumn("day_num", F.datediff(F.to_date("event_timestamp"), F.lit(EPOCH)))
              .withColumn("rv", F.coalesce(F.col("revision_is_identity_revert").cast("int"), F.lit(0))))
    ud = rev.groupBy("ukey", "day_num").agg(F.sum("rv").alias("rv_made"))
    # rowsBetween(unboundedPreceding, -1): yalnızca daha ÖNCEKİ günler (bugün dahil değil)
    w = Window.partitionBy("ukey").orderBy("day_num").rowsBetween(Window.unboundedPreceding, -1)
    ud = ud.withColumn("prior_rv", F.coalesce(F.sum("rv_made").over(w), F.lit(0)))
    pdays = (rev.select("page_id", "ukey", "day_num").distinct()
                .join(ud.select("ukey", "day_num", "prior_rv"), ["ukey", "day_num"]))
    agg = pdays.groupBy("page_id", "day_num").agg(
        F.max("prior_rv").alias("max_prior_rv"),
        F.avg("prior_rv").alias("avg_prior_rv"),
        F.avg((F.col("prior_rv") > 0).cast("double")).alias("share_prior_reverters"),
    )
    grid = grid.join(agg, ["page_id", "day_num"], "left").fillna(0.0, FEATS_USER)
    return grid, FEATS_USER


# ---------------------------------------------------------------- metrikler
def rank_order(score, rng):
    """Skora göre azalan sıra; eşitlikte rastgele (tohumlu)."""
    return np.lexsort((rng.random(len(score)), -np.asarray(score, dtype=float)))


def weighted_stats(y_sorted, w, ks):
    """y_sorted: sıralanmış etiketler; w: satır ağırlıkları (bootstrap çokluğu). Ağırlık 1 -> normal metrik."""
    wy = w * y_sorted
    tp = np.cumsum(wy)
    n = np.cumsum(w)
    npos = tp[-1]
    if npos <= 0 or n[-1] <= 0:
        return None
    ap = float(np.sum(wy * tp / np.maximum(n, 1e-12)) / npos)
    base = npos / n[-1]
    out = {"ap": ap, "base": float(base)}
    for k in ks:
        i = int(np.searchsorted(n, k, side="right"))
        i = min(max(i, 1), len(n)) - 1
        prec = tp[i] / max(n[i], 1e-12)
        out[f"hits@{k}"] = float(tp[i])
        out[f"P@{k}"] = float(prec)
        out[f"lift@{k}"] = float(prec / base) if base > 0 else 0.0
    return out


# ---------------------------------------------------------------- model
def fit_and_score(train, test_keys, test, feats, trees, seed):
    ntr = train.count()
    ptr = train.filter("label = 1").count()
    wpos = (ntr - ptr) / float(max(ptr, 1))
    train = train.withColumn("w", F.when(F.col("label") == 1, F.lit(wpos)).otherwise(F.lit(1.0)))
    asm = VectorAssembler(inputCols=feats, outputCol="raw", handleInvalid="keep")
    sc = StandardScaler(inputCol="raw", outputCol="features", withMean=False, withStd=True)
    lr = Pipeline(stages=[asm, sc, LogisticRegression(labelCol="label", weightCol="w", maxIter=60, regParam=0.01)])
    rf = Pipeline(stages=[asm, RandomForestClassifier(labelCol="label", featuresCol="raw", weightCol="w",
                                                     numTrees=trees, maxDepth=8, seed=seed)])
    scores = {}
    for name, pipe in (("logreg", lr), ("random_forest", rf)):
        m = pipe.fit(train)
        p = (m.transform(test)
              .select("page_id", "day_num", vector_to_array("probability")[1].alias("s"))
              .toPandas().sort_values(["page_id", "day_num"]).reset_index(drop=True))
        assert (p["page_id"].values == test_keys["page_id"].values).all() and \
               (p["day_num"].values == test_keys["day_num"].values).all(), "test satırları hizalanamadı"
        scores[name] = p["s"].values
    return scores


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["all", "onset"], default="all")
    ap.add_argument("--min-reverts7", type=int, default=1)
    ap.add_argument("--warmup", type=int, default=14)
    ap.add_argument("--folds", type=int, default=3, help="rolling-origin kesim sayısı")
    ap.add_argument("--test-days", type=int, default=10, help="her kesimin test pencere uzunluğu (gün)")
    ap.add_argument("--k", type=int, nargs="+", default=[50, 200])
    ap.add_argument("--trees", type=int, default=80)
    ap.add_argument("--boot", type=int, default=300, help="bootstrap tekrar sayısı")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--calm-days", type=int, default=14,
                    help="onset modu: son N gündür (bugün dahil) kavgası olmayan sayfalar. 14 = orijinal tanım")
    ap.add_argument("--user-features", choices=["off", "on", "both"], default="both",
                    help="sızıntısız kullanıcı geçmişi öznitelikleri: kapalı / açık / ikisini de çalıştır")
    a = ap.parse_args()
    mode_label = a.mode if (a.mode == "all" or a.calm_days == 14) else f"onset{a.calm_days}"

    spark = C.get_spark("08b_ml_eval")
    ml08 = load_ml08()
    try:
        res = ml08.build_table(spark, use_graph=False)
    except TypeError:
        res = ml08.build_table(spark)
    grid = res[0] if isinstance(res, tuple) else res

    user_cols = []
    if a.user_features != "off":
        grid, user_cols = add_user_history(spark, grid)

    mx = grid.agg(F.max("day_num")).first()[0]
    mn = grid.agg(F.min("day_num")).first()[0]
    grid = grid.filter(F.col("day_num") < mx)  # son günün etiketi gözlenemez
    last_day = mx - 1
    if a.mode == "onset" and a.calm_days != 14:
        # sakinlik penceresi tam ızgara üzerinde hesaplanır (aday filtresinden önce)
        wc = Window.partitionBy("page_id").orderBy("day_num").rangeBetween(-(a.calm_days - 1), 0)
        grid = grid.withColumn("calm_n", F.sum("conflict").over(wc))
    cand = grid.filter((F.col("reverts_7") >= a.min_reverts7) & (F.col("day_num") >= mn + a.warmup))
    if a.mode == "onset":
        cand = cand.filter("conflict_14 = 0") if a.calm_days == 14 else cand.filter("calm_n = 0").drop("calm_n")
    cand = cand.cache()

    cols = set(grid.columns)
    base_feats = [c for c in FEATS_BASE if c in cols]
    if a.mode == "all":
        base_feats += [c for c in FEATS_CONFLICT if c in cols]
    elif a.calm_days < 14:  # daha kısa sakinlik: daha eski kavga geçmişi bilgi taşır
        base_feats += [c for c in ("conflict_7", "conflict_14") if c in cols and
                       (c == "conflict_14" or a.calm_days < 7)]
    variants = []
    if a.user_features in ("off", "both"):
        variants.append(("", base_feats))
    if a.user_features in ("on", "both") and user_cols:
        variants.append(("+user", base_feats + user_cols))

    rng = np.random.default_rng(a.seed)
    T, F_ = a.test_days, a.folds
    pooled, fold_rows = [], []
    print(f"mod={mode_label} | veri günleri: {day_str(mn)} .. {day_str(last_day)} | warmup={a.warmup} gün")
    for i in range(F_):
        t0 = last_day - T * (F_ - i) + 1
        t1 = t0 + T - 1
        train = cand.filter(F.col("day_num") <= t0 - 2)  # t0-1 satırının etiketi t0'dan gelir: atla
        test = cand.filter((F.col("day_num") >= t0) & (F.col("day_num") <= t1))
        keys = (test.select("page_id", "day_num", "label", "reverts_3", *( ["conflict"] if a.mode == "all" else []))
                    .toPandas().sort_values(["page_id", "day_num"]).reset_index(drop=True))
        ntr = train.count()
        ptr = train.filter("label = 1").count()
        nte, pte = len(keys), int(keys["label"].sum())
        print(f"[fold {i+1}/{F_}] eğitim: <= {day_str(t0 - 2)} ({ntr} satır, {ptr} poz) | "
              f"test: {day_str(t0)} .. {day_str(t1)} ({nte} satır, {pte} poz, taban {pte / max(nte, 1):.4f})")
        if ptr < 5 or pte < 5:
            print("   !! çok az pozitif, bu kesim atlandı")
            continue
        df = keys.copy()
        df["fold"] = i + 1
        for suffix, feats in variants:
            sc = fit_and_score(train, keys, test, feats, a.trees, a.seed)
            for name, s in sc.items():
                df[name + suffix] = s
        df["reverts3"] = df["reverts_3"].astype(float)
        df["rule_>3_reverts_in_3d"] = (df["reverts_3"] > 3).astype(float)
        if a.mode == "all":
            df["persist(conflict_today)"] = df["conflict"].astype(float)
        pooled.append(df)
    if not pooled:
        print("hiç kesim değerlendirilemedi; --test-days / --folds değerlerini küçültün ya da daha uzun veri kullanın")
        return

    P = pd.concat(pooled, ignore_index=True)
    models = [c for c in P.columns if c not in
              ("page_id", "day_num", "label", "reverts_3", "conflict", "fold", "reverts3")] + ["reverts3"]
    models = [m for m in dict.fromkeys(models) if m in P.columns]
    # önce öğrenilen modeller, sonra baseline'lar
    order_pref = [m for m in models if m.startswith(("logreg", "random_forest"))] + \
                 [m for m in models if not m.startswith(("logreg", "random_forest"))]
    models = order_pref

    y = P["label"].values.astype(float)
    pid_idx, uniq = pd.factorize(P["page_id"])
    npages = len(uniq)
    ranks = {}
    for m in models:
        o = rank_order(P[m].values, np.random.default_rng(a.seed + 1))
        ranks[m] = (y[o], pid_idx[o])

    ks = a.k
    metric_names = ["ap"] + [f"lift@{k}" for k in ks] + [f"hits@{k}" for k in ks]
    point = {m: weighted_stats(ranks[m][0], np.ones(len(y)), ks) for m in models}

    boot = {m: {mn_: [] for mn_ in metric_names} for m in models}
    for _ in range(a.boot):
        mult = rng.multinomial(npages, np.full(npages, 1.0 / npages)).astype(float)
        for m in models:
            ys, ps = ranks[m]
            st = weighted_stats(ys, mult[ps], ks)
            if st is None:
                continue
            for mn_ in metric_names:
                boot[m][mn_].append(st[mn_])

    def ci(vals):
        v = np.asarray(vals, dtype=float)
        return (float(np.percentile(v, 2.5)), float(np.percentile(v, 97.5))) if len(v) else (np.nan, np.nan)

    base_rate = point[models[0]]["base"]
    print(f"\n=== {mode_label.upper()} | havuzlanmış test: {len(P)} satır, {int(y.sum())} pozitif, "
          f"taban oran {base_rate:.4f}, {npages} sayfa, bootstrap={a.boot} ===")
    hdr = f"{'model':<28}{'AP':>8}  {'AP %95 GA':<18}" + "".join(f"{'lift@'+str(k):>10}  {'GA':<16}" for k in ks)
    print(hdr)
    rows = []
    for m in models:
        p = point[m]
        lo, hi = ci(boot[m]["ap"])
        line = f"{m:<28}{p['ap']:>8.4f}  [{lo:.4f}, {hi:.4f}]  "
        rows.append(dict(mode=mode_label, model=m, metric="ap", point=round(p["ap"], 4), lo=round(lo, 4), hi=round(hi, 4)))
        for k in ks:
            l2, h2 = ci(boot[m][f"lift@{k}"])
            line += f"{p[f'lift@{k}']:>8.1f}  [{l2:.1f}, {h2:.1f}]  "
            rows.append(dict(mode=mode_label, model=m, metric=f"lift@{k}", point=round(p[f"lift@{k}"], 2),
                             lo=round(l2, 2), hi=round(h2, 2)))
            rows.append(dict(mode=mode_label, model=m, metric=f"hits@{k}", point=round(p[f"hits@{k}"], 1),
                             lo="", hi=""))
        print(line)

    # eşleştirilmiş farklar
    def has(m):
        return m in models
    pairs = []
    for learned in [m for m in models if m.startswith(("logreg", "random_forest"))]:
        for bl in ("persist(conflict_today)", "reverts3"):
            if has(bl):
                pairs.append((learned, bl))
    for suffix_model in ("random_forest", "logreg"):
        if has(suffix_model) and has(suffix_model + "+user"):
            pairs.append((suffix_model + "+user", suffix_model))
    print("\nEşleştirilmiş fark (A - B), sayfa-bootstrap %95 GA. GA 0'ı içermiyorsa fark güvenilir sayılır.")
    for A, B in pairs:
        for mname in ["ap", f"lift@{max(ks)}"]:
            n_ = min(len(boot[A][mname]), len(boot[B][mname]))
            d = np.asarray(boot[A][mname][:n_]) - np.asarray(boot[B][mname][:n_])
            lo, hi = ci(d)
            pt = point[A][mname if mname == "ap" else mname] - point[B][mname]
            sig = "ANLAMLI" if (lo > 0 or hi < 0) else "belirsiz"
            print(f"  {A} - {B:<26} {mname:<9} fark={pt:+.4f}  [{lo:+.4f}, {hi:+.4f}]  {sig}")
            rows.append(dict(mode=mode_label, model=f"{A} - {B}", metric=f"diff_{mname}",
                             point=round(pt, 4), lo=round(lo, 4), hi=round(hi, 4)))

    # kesim bazlı AP (yalnızca nokta tahmini)
    print("\nKesim bazlı AP (kesimler arası tutarlılık):")
    for f in sorted(P["fold"].unique()):
        sub = P[P["fold"] == f]
        yy = sub["label"].values.astype(float)
        if yy.sum() == 0:
            continue
        parts = []
        for m in models:
            o = rank_order(sub[m].values, np.random.default_rng(a.seed + 1))
            parts.append(f"{m}={weighted_stats(yy[o], np.ones(len(yy)), ks)['ap']:.4f}")
        print(f"  kesim {int(f)}: " + " | ".join(parts))

    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    out = os.path.join(C.RESULTS_DIR, "ml_eval.csv")
    keep = []
    if os.path.exists(out):
        with open(out, newline="") as fh:
            keep = [r for r in csv.DictReader(fh) if r["mode"] != mode_label]
    with open(out, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["mode", "model", "metric", "point", "lo", "hi"])
        w.writeheader()
        w.writerows(keep + rows)
    print("yazıldı:", out)


if __name__ == "__main__":
    main()
