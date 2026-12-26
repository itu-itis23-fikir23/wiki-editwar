"""Adım 6b: Kavga (edit war) tanımı v2 + dışsal doğrulama.

TANIM v2 (README'de "Kavga tanımı v2" bölümünde gerekçeleriyle anlatılıyor):
  1. Botların yaptığı/maruz kaldığı revert'ler atılır (eskisi gibi).
  2. Açıkça vandalizm/spam/sock temizliği olarak işaretlenmiş revert'ler atılır:
     geri alan düzenlemenin özetinde vandal, rvv, spam, test edit, nonsense, non-constructive,
     sock, block evasion, LTA, WP:BMB, WP:DENY, gibberish geçiyorsa ya da düzenleme
     Huggle / AntiVandal / WikiShield / CVPI (Interceptor) gibi vandalizm devriyesi araçlarıyla
     yapıldıysa. Özette "good faith" / "AGF" geçiyorsa vandalizm sayılmaz.
     (Rollback, Twinkle, RedWarn gibi genel araçlar tek başına vandalizm sayılmaz; içerik
     kavgalarında da kullanılıyorlar.)
  3. Bir sayfadaki kalan revert'ler zaman sırasına dizilir; aralarında 24 saatten uzun boşluk
     olmayan revert'ler tek bir "çatışma zinciri" (epizot) sayılır. (Takvim günü sınırı yok.)
  4. Bir epizot, içinde EN AZ BİR KULLANICI hem en az K=2 kez geri aldıysa hem de en az K=2 kez
     geri alındıysa EDIT WAR sayılır (en az iki tur karşılıklı "üstüne yazma"; karşı taraf tek
     kişi olmak zorunda değil, bir kişi birden çok kişiye karşı da savaşabilir).
  5. Kavgalı sayfa-günler: edit war epizotunun başladığı günden bittiği güne kadar her gün.

Eski tanım (04_editwar.py, D0): aynı takvim gününde iki kullanıcı birbirini en az birer kez geri
aldıysa o sayfa-gün kavgalı. 04_editwar.py değiştirilmedi; karşılaştırma için çalışmaya devam ediyor.

Kullanım:
  LOCAL=1 python src/04b_editwar_v2.py [--k 2] [--gap-hours 24] [--an3 reference/an3_reports.csv]
                                      [--blocks reference/block_log.csv] [--block-filter] [--as-default]
Girdi : parquet/reverts_enriched (04a), varsa parquet/conflict_page_days (04, D0 karşılaştırması)
Çıktı : parquet/editwar_episodes_v2   (page_id, ep, start, end, n_reverts, n_users, k_max, top_user)
        parquet/conflict_page_days_v2 (page_id, day, n_episodes, k_max)
        results/editwar_v2_eval.csv   (D0 ve v2 için hacim + AN3 recall/örtüşme + edit-warring engeli
                                       recall/teyit; engelleme kaydı varsa)
  --as-default: 07_graph.py ve 08_ml.py'nin okuduğu parquet/conflict_page_days'i v2 ile değiştirir
                (eskisi parquet/conflict_page_days_d0 olarak saklanır). Bu iki betikte değişiklik yok.
"""
import argparse
import csv
import os

from pyspark.sql import Window
from pyspark.sql import functions as F

import common as C

VAND_TAGS = ["huggle", "AntiVandal script", "WikiShield script", "CVPI"]
VAND_RE = (r"(?i)(vandal|\brvv\b|\brv ?v\b|spam|test edit|nonsense|non-?constructive|\bsock|"
           r"block evasion|\bLTA\b|WP:BMB|WP:DENY|gibberish)")
GOOD_RE = r"(?i)(good ?faith|\bAGF\b)"


def vandal_flag(df):
    tags = F.split(F.coalesce(F.col("rr_tags"), F.lit("")), ",")
    tag_hit = F.lit(False)
    for t in VAND_TAGS:
        tag_hit = tag_hit | F.array_contains(tags, t)
    com = F.coalesce(F.col("rr_comment"), F.lit(""))
    return (tag_hit | com.rlike(VAND_RE)) & ~com.rlike(GOOD_RE)


def escalation_times(a, k):
    """Her epizotun 'savaş ilan edildiği' an: bir kullanıcının hem k. kez geri aldığı hem k. kez geri
    alındığı ilk an. Bu an o güne kadarki revert'lerle bilinebilir (gelecek bilgisi gerekmez)."""
    ev = (a.select("page_id", "ep", F.col("reverter").alias("u"), "ts", "reverting_rev",
                   F.lit(1).alias("rv"), F.lit(0).alias("rd")).dropDuplicates(["page_id", "ep", "u", "reverting_rev"])
          .union(a.select("page_id", "ep", F.col("reverted").alias("u"), "ts", "reverting_rev",
                          F.lit(0).alias("rv"), F.lit(1).alias("rd")).dropDuplicates(["page_id", "ep", "u", "reverting_rev"])))
    wu = (Window.partitionBy("page_id", "ep", "u").orderBy("ts", "reverting_rev", "rv")
          .rowsBetween(Window.unboundedPreceding, 0))
    ev = ev.withColumn("c_rv", F.sum("rv").over(wu)).withColumn("c_rd", F.sum("rd").over(wu))
    return (ev.filter((F.col("c_rv") >= k) & (F.col("c_rd") >= k))
            .groupBy("page_id", "ep").agg(F.min("ts").alias("esc_ts_long"))
            .withColumn("esc_ts", F.col("esc_ts_long").cast("timestamp")).drop("esc_ts_long"))


def build(spark, k=2, gap_hours=24, blocks=None, label_days="causal"):
    e = spark.read.parquet(C.path("parquet", "reverts_enriched"))
    e = e.filter(~F.col("reverter_is_bot") & ~F.col("reverted_is_bot"))
    e = e.withColumn("vand", vandal_flag(e))
    if blocks is not None:
        # (isteğe bağlı) geri alınan kişi 7 gün içinde vandalizm/spam/kullanıcı adı/filtre sebebiyle
        # engellendiyse revert vandalizm temizliği sayılır. Sonradan gelen bilgiyi kullanır: etiket için
        # uygun, gerçek zamanlı uyarı için değil.
        vb = blocks.filter(F.col("reason_class").isin("vandal", "spam", "username", "filter")).select(
            F.col("ukey").alias("b_u"), F.col("ts").alias("b_ts"))
        hit = (e.select("reverting_rev", "reverted", "revert_ts")
               .join(vb, (F.col("reverted") == F.col("b_u"))
                     & (F.col("b_ts") >= F.col("revert_ts") - F.expr("INTERVAL 1 HOUR"))
                     & (F.col("b_ts") <= F.col("revert_ts") + F.expr("INTERVAL 7 DAYS")))
               .select("reverting_rev", "reverted").distinct().withColumn("vblk", F.lit(True)))
        e = (e.join(hit, ["reverting_rev", "reverted"], "left")
             .withColumn("vand", F.col("vand") | F.coalesce(F.col("vblk"), F.lit(False))).drop("vblk"))
    total = e.dropDuplicates(["reverting_rev"]).count()
    vand = e.filter("vand").dropDuplicates(["reverting_rev"]).count()
    print(f"bot dışı geri alma işlemi: {total} | vandalizm/spam/sock temizliği olarak atılan: {vand} "
          f"({100.0 * vand / max(total, 1):.1f}%)")
    a = e.filter(~F.col("vand")).dropDuplicates(["reverting_rev", "reverted"])

    # 24 saatten uzun boşlukla ayrılan zincirler (sayfa başına)
    w = Window.partitionBy("page_id").orderBy("ts", "reverting_rev")
    a = a.withColumn("ts", F.col("revert_ts").cast("long"))
    a = a.withColumn("prev", F.lag("ts").over(w))
    a = a.withColumn("new", F.when(F.col("prev").isNull() | (F.col("ts") - F.col("prev") > gap_hours * 3600), 1).otherwise(0))
    a = a.withColumn("ep", F.sum("new").over(w.rowsBetween(Window.unboundedPreceding, 0)))

    rv = a.groupBy("page_id", "ep", F.col("reverter").alias("u")).agg(F.countDistinct("reverting_rev").alias("n_rv"))
    rd = a.groupBy("page_id", "ep", F.col("reverted").alias("u")).agg(F.countDistinct("reverting_rev").alias("n_rd"))
    u = (rv.join(rd, ["page_id", "ep", "u"], "full").fillna(0, ["n_rv", "n_rd"])
         .withColumn("k", F.least("n_rv", "n_rd")))
    wk = Window.partitionBy("page_id", "ep").orderBy(F.desc("k"), F.desc("n_rv"))
    top = (u.withColumn("r", F.row_number().over(wk)).filter("r = 1")
           .select("page_id", "ep", F.col("k").alias("k_max"), F.col("u").alias("top_user")))
    users = u.groupBy("page_id", "ep").agg(F.count("*").alias("n_users"))
    ep = (a.groupBy("page_id", "ep").agg(
              F.min("revert_ts").alias("start"), F.max("revert_ts").alias("end"),
              F.countDistinct("reverting_rev").alias("n_reverts"),
              F.last("page_title", ignorenulls=True).alias("page_title"))
          .join(top, ["page_id", "ep"]).join(users, ["page_id", "ep"]))
    # tüm epizotlar (savaşa dönüşmeyenler dahil): mut_ts = ilk karşılıklı revert anı (k=1),
    # esc_ts = savaş ilanı (k). 13_escalation.py bunları kullanır.
    allep = (ep.join(escalation_times(a, 1).withColumnRenamed("esc_ts", "mut_ts"), ["page_id", "ep"], "left")
               .join(escalation_times(a, k), ["page_id", "ep"], "left"))
    allep.write.mode("overwrite").parquet(C.path("parquet", "revert_episodes_v2"))
    (a.select("page_id", "ep", "reverting_rev", "reverter", "reverted", "revert_ts")
       .write.mode("overwrite").parquet(C.path("parquet", "v2_actions")))
    allep = spark.read.parquet(C.path("parquet", "revert_episodes_v2"))
    wars = allep.filter(F.col("k_max") >= k).drop("mut_ts")
    wars.write.mode("overwrite").parquet(C.path("parquet", "editwar_episodes_v2"))
    wars = spark.read.parquet(C.path("parquet", "editwar_episodes_v2"))

    # Kavgalı sayfa-günler. "causal" (varsayılan): savaşın ilan edildiği günden (esc_ts) bitişe kadar.
    # Böylece t günü etiketi sadece t gününün sonuna kadar olan revert'lerle belirlenir; tahmin
    # modelinin öznitelikleri (bugün/son 7/14 günde kavga var mı) geleceği sızdırmaz.
    # "full": epizotun ilk revert'inden bitişe kadar (tespit/doğrulama için daha uygun, ML için sızdırır).
    first = F.to_date("esc_ts") if label_days == "causal" else F.to_date("start")
    days = (wars.withColumn("day", F.explode(F.sequence(first, F.to_date("end"))))
            .groupBy("page_id", "day").agg(F.count("*").alias("n_episodes"), F.max("k_max").alias("k_max")))
    days.write.mode("overwrite").parquet(C.path("parquet", "conflict_page_days_v2"))
    part = (a.select("page_id", "ep", F.col("reverter").alias("u"))
            .union(a.select("page_id", "ep", F.col("reverted").alias("u"))).distinct()
            .join(wars.select("page_id", "ep", "start", "end"), ["page_id", "ep"]))
    return wars, spark.read.parquet(C.path("parquet", "conflict_page_days_v2")), part


def find_ref(explicit, name):
    for p in (explicit, os.path.join("reference", name), C.path("reference", name)):
        if p and (C._is_uri(p) or os.path.exists(p)):  # gs://... gibi URI'ler doğrudan kabul edilir
            return p
    return None


def load_blocks(spark, path):
    """reference/block_log.csv (12b) -> ukey ile eşlenmiş engellemeler. Kullanıcı adı -> ukey eşlemesi
    revisions tablosundaki event_user_text(_historical) ile yapılır (geçici hesaplar dahil)."""
    b = (spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(path)
         .withColumn("ts", F.to_timestamp("ts"))
         .withColumn("target", F.regexp_replace("target", " ", "_")))
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    rev = C.add_ukey(rev, rev.columns)
    names = [c for c in ("event_user_text_historical", "event_user_text") if c in rev.columns]
    nm = (rev.select("ukey", F.explode(F.array(*[F.col(c) for c in names])).alias("name"))
          .filter(F.col("name").isNotNull())
          .withColumn("name", F.regexp_replace("name", " ", "_")).distinct())
    nm = nm.groupBy("name").agg(F.first("ukey").alias("ukey"))
    b = b.join(nm, b.target == nm.name, "left").withColumn("ukey", F.coalesce("ukey", "target")).drop("name")
    return b


def block_eval(spark, blocks, part, label):
    """'edit warring' engellemeleriyle doğrulama.
    recall : engellenen kişinin engelden önceki 3 gün içinde geri alma yaptığı (kısmi engelse sadece
             engellendiği) sayfada, o kişinin katıldığı ve pencereyle örtüşen bir kavga epizotu var mı?
    teyit  : katılımcılarından biri [başlangıç-1 gün, bitiş+3 gün] içinde edit-warring engeli yiyen
             epizotların payı."""
    ewb = blocks.filter(F.col("reason_class") == "editwar").withColumn("bid", F.monotonically_increasing_id())
    e = spark.read.parquet(C.path("parquet", "reverts_enriched")).filter(~F.col("reverter_is_bot"))
    acts = e.select("page_id", "page_title", F.col("reverter").alias("u"), "revert_ts")
    cases = (ewb.join(acts, (acts.u == ewb.ukey)
                      & (acts.revert_ts >= ewb.ts - F.expr("INTERVAL 3 DAYS"))
                      & (acts.revert_ts <= ewb.ts + F.expr("INTERVAL 1 HOUR")))
             .filter(F.col("partial_pages").isNull() | (F.col("partial_pages") == "")
                     | F.array_contains(F.split("partial_pages", r"\|"), F.col("page_title")))
             .select("bid", "page_id", F.col("ukey").alias("cu"), F.col("ts").alias("bts")).distinct())
    n_cases = cases.select("bid").distinct().count()
    hit = (cases.join(part, (part.page_id == cases.page_id) & (part.u == cases.cu)
                      & (part.start <= cases.bts + F.expr("INTERVAL 1 HOUR"))
                      & (part.end >= cases.bts - F.expr("INTERVAL 3 DAYS")))
           .select("bid").distinct().count())
    conf = (part.join(ewb.select(F.col("ukey").alias("bu"), F.col("ts").alias("bt")),
                      (F.col("u") == F.col("bu")) & (F.col("bt") >= F.col("start") - F.expr("INTERVAL 1 DAY"))
                      & (F.col("bt") <= F.col("end") + F.expr("INTERVAL 3 DAYS")))
            .select("page_id", "ep").distinct().count())
    n_ep = part.select("page_id", "ep").distinct().count()
    rec = hit / max(n_cases, 1)
    print(f"  [{label}] edit-warring engeli recall: {rec:.3f} ({hit}/{n_cases} ulaşılabilir vaka) | "
          f"engelle teyit edilen epizot: %{100.0 * conf / max(n_ep, 1):.2f}")
    return {"ewblock_cases": n_cases, "ewblock_recall": round(rec, 4),
            "ewblock_confirmed_pct": round(100.0 * conf / max(n_ep, 1), 3)}


def find_an3(explicit):
    for p in (explicit, os.path.join("reference", "an3_reports.csv"), C.path("reference", "an3_reports.csv")):
        if p and (C._is_uri(p) or os.path.exists(p)):
            return p
    return None


def an3_eval(spark, an3_path, intervals, label):
    """intervals: page_id, start, end (timestamp). AN3 recall (sayfa + zaman penceresi) ve örtüşme."""
    an = (spark.read.option("header", True).csv(an3_path)
          .filter(F.col("ns0") == "True")
          .withColumn("report_ts", F.to_timestamp("report_ts")))
    titles = spark.read.parquet(C.path("parquet", "reverts_enriched")).select("page_id", "page_title").distinct()
    an = an.join(titles, "page_title")
    # zaman penceresi: listelenen revert'lerin zamanı (identity revert olarak bulunanlar) ±1 gün;
    # hiçbiri bulunamazsa şikâyet zamanı -3 / +1 gün
    rts = spark.read.parquet(C.path("parquet", "reverts_enriched")).select("reverting_rev", "revert_ts").distinct()
    ids = (an.withColumn("rid", F.explode(F.split("revert_rev_ids", r"\|")))
           .filter(F.col("rid") != "").withColumn("rid", F.col("rid").cast("long"))
           .join(rts, F.col("rid") == F.col("reverting_rev"))
           .groupBy("page_id", "page_title", "reported_user", "report_ts")
           .agg(F.min("revert_ts").alias("t0"), F.max("revert_ts").alias("t1")))
    an = (an.join(ids, ["page_id", "page_title", "reported_user", "report_ts"], "left")
          .withColumn("lo", F.coalesce(F.col("t0") - F.expr("INTERVAL 1 DAY"), F.col("report_ts") - F.expr("INTERVAL 3 DAYS")))
          .withColumn("hi", F.coalesce(F.col("t1") + F.expr("INTERVAL 1 DAY"), F.col("report_ts") + F.expr("INTERVAL 1 DAY")))
          .withColumn("rid_row", F.monotonically_increasing_id()))
    iv = intervals.select("page_id", F.col("start").alias("s"), F.col("end").alias("e"))
    hit = (an.join(iv, (an.page_id == iv.page_id) & (iv.s <= an.hi) & (iv.e >= an.lo), "left")
           .groupBy("rid_row", "result_class").agg(F.max(F.col("s").isNotNull().cast("int")).alias("hit")))
    n_rep = hit.count()
    recall = hit.agg(F.avg("hit")).first()[0]
    rec_ok = hit.filter(F.col("result_class").isin("blocked", "protected")).agg(F.avg("hit")).first()[0]
    ov = (iv.join(an.select("page_id", "lo", "hi"), (iv.page_id == an.page_id) & (iv.s <= an.hi) & (iv.e >= an.lo), "left")
          .groupBy(iv.page_id, "s", "e").agg(F.max(F.col("lo").isNotNull().cast("int")).alias("o")))
    overlap = ov.agg(F.avg("o")).first()[0]
    print(f"  [{label}] AN3 recall: {recall:.3f} (blocked/protected: {rec_ok:.3f}) | "
          f"AN3 ile örtüşen aralık: %{100 * overlap:.2f} | AN3 rapor: {n_rep}")
    return {"an3_reports": n_rep, "an3_recall": round(recall, 4), "an3_recall_blocked_protected": round(rec_ok, 4),
            "an3_overlap_pct": round(100 * overlap, 3)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--k", type=int, default=2)
    ap.add_argument("--gap-hours", type=float, default=24)
    ap.add_argument("--an3", default=None)
    ap.add_argument("--blocks", default=None, help="reference/block_log.csv (12b); varsa doğrulamada kullanılır")
    ap.add_argument("--block-filter", action="store_true",
                    help="geri alınanı 7 gün içinde vandalizm/spam engeli yiyen revert'leri de at (isteğe bağlı)")
    ap.add_argument("--label-days", choices=["causal", "full"], default="causal",
                    help="causal: ilan anından bitişe (ML için, sızıntısız); full: ilk revert'ten bitişe")
    ap.add_argument("--as-default", action="store_true")
    a = ap.parse_args()

    spark = C.get_spark("04b_editwar_v2")
    bpath = find_ref(a.blocks, "block_log.csv")
    blocks = load_blocks(spark, bpath).cache() if bpath else None
    with C.Timer() as t:
        wars, days, part = build(spark, a.k, a.gap_hours, blocks if a.block_filter else None, a.label_days)
    n_ep, n_days, n_pages = wars.count(), days.count(), days.select("page_id").distinct().count()
    print(f"edit war epizotu (v2, k>={a.k}, {a.gap_hours:g}s zincir): {n_ep} | kavgalı sayfa-gün ({a.label_days}): "
          f"{n_days} | sayfa: {n_pages}")
    wars.select(F.expr("percentile_approx((cast(esc_ts as long) - cast(start as long)) / 3600.0, array(0.5, 0.9))")
                .alias("ilk_revert_ile_ilan_arasi_saat_p50_p90"),
                F.avg((F.to_date("esc_ts") > F.to_date("start")).cast("int")).alias("ilan_ertesi_gun_payi")).show(truncate=False)
    C.log_bench("editwar_v2", os.environ.get("MODE_LABEL", "spark-local"), os.environ.get("SIZE_LABEL", "1month"), t.seconds)

    print("En çok kavga günü olan sayfalar (v2):")
    (days.groupBy("page_id").agg(F.count("*").alias("war_days"), F.max("k_max").alias("k_max"))
     .join(wars.groupBy("page_id").agg(F.last("page_title", ignorenulls=True).alias("page_title"),
                                       F.count("*").alias("episodes")), "page_id")
     .orderBy(F.desc("war_days"), F.desc("episodes")).show(15, truncate=False))

    tag = " + vandalizm engeli filtresi" if (a.block_filter and blocks is not None) else ""
    rows = [{"tanim": f"v2 (k>={a.k}, {a.gap_hours:g}s zincir, vandalizm hariç{tag})", "epizot": n_ep,
             "sayfa_gun": n_days, "sayfa": n_pages}]
    d0_path = C.path("parquet", "conflict_page_days")
    d0 = None
    try:
        d0 = spark.read.parquet(C.path("parquet", "conflict_page_days_d0"))
    except Exception:
        try:
            d0 = spark.read.parquet(d0_path)
            if "mutual_pairs" not in d0.columns:  # zaten v2 ile değiştirilmiş
                d0 = None
        except Exception:
            d0 = None
    if d0 is not None:
        rows.insert(0, {"tanim": "D0 (04_editwar: aynı takvim günü, karşılıklı 1-1)", "epizot": d0.count(),
                        "sayfa_gun": d0.count(), "sayfa": d0.select("page_id").distinct().count()})

    an3 = find_an3(a.an3)
    if an3:
        print("AN3 doğrulaması:", an3)
        if d0 is not None:
            iv0 = d0.select("page_id", F.col("day").cast("timestamp").alias("start"),
                            (F.col("day").cast("timestamp") + F.expr("INTERVAL 86399 SECONDS")).alias("end"))
            rows[0].update(an3_eval(spark, an3, iv0, "D0"))
        rows[-1].update(an3_eval(spark, an3, wars, "v2"))
    else:
        print("AN3 dosyası yok (reference/an3_reports.csv); 12_an3_groundtruth.py ile üretin.")
    if blocks is not None:
        print("Edit-warring engelleri ile doğrulama:", bpath)
        rows[-1].update(block_eval(spark, blocks, part, "v2"))
    else:
        print("Engelleme kaydı yok (reference/block_log.csv); 12b_block_log.py ile üretin.")

    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    out = os.path.join(C.RESULTS_DIR, "editwar_v2_eval.csv")
    keys = sorted({k for r in rows for k in r}, key=lambda x: list(rows[-1].keys()).index(x) if x in rows[-1] else 99)
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    print("yazıldı:", out)

    if a.as_default:
        try:
            cur = spark.read.parquet(d0_path)
            if "mutual_pairs" in cur.columns:
                cur.write.mode("overwrite").parquet(C.path("parquet", "conflict_page_days_d0"))
        except Exception:
            pass
        spark.read.parquet(C.path("parquet", "conflict_page_days_v2")).write.mode("overwrite").parquet(d0_path)
        print("conflict_page_days artık v2 (eskisi: conflict_page_days_d0). 07_graph / 08_ml v2 ile çalışır.")


if __name__ == "__main__":
    main()
