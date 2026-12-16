"""Gerçek zamanlı edit war uyarıları (kavga tanımı v2) - Spark Structured Streaming + Kafka.

06_stream_alerts.py'yi değiştirmez. Oradaki pencere sorguları yerine her sayfanın revert zincirini
olay olay izler; tanım 04b_editwar_v2.py ile birebir aynıdır:
  * bot revert'leri gelmez (05b göndermez); vandalizm/spam/sock temizliği olan revert'ler zincire girmez
    (aynı özet/araç kuralı), ama sayfa geçmişine sayılır
  * aynı sayfada aralarında 24 saatten uzun boşluk olmayan revert'ler tek zincir
Üretilen uyarılar:
  * ESC  (erken uyarı) : zincirde ilk karşılıklı revert ("A, B'yi; B de A'yı geri aldı") geldiği anda,
                         13_escalation.py'nin kaydettiği GBT modeliyle "24 saat içinde edit war'a
                         dönüşme" olasılığı hesaplanır. Olasılık --risk-threshold üstündeyse YÜKSEK RİSK.
  * WAR  (ilan)        : bir kullanıcı 2. kez geri alıp 2. kez geri alındığı anda (v2 edit war'ı).
Ölçülenler: işleme hızı (olay/sn), uyarı gecikmesi (uyarının üretildiği an - tetikleyen mesajın Kafka'ya
girdiği an; sadece Kafka modunda anlamlı), ve akışın sonunda ESC skorlarının gerçek sonuçla
(aynı zincirde 24 saat içinde WAR gelmiş mi) karşılaştırması.

Durum (state) sürücü tarafında, foreachBatch içinde Python sözlüklerinde tutulur. Kafka anahtarı
page_id olduğu için bir sayfanın olayları aynı partition'da ve sırasıyla gelir.

Kullanım:
  # önce: python src/13_escalation.py --save-model runs/1y/models/esc_gbt --train-until 2026-10-01 --skip-eval
  LOCAL=1 python src/06b_stream_v2.py --source kafka --topic reverts_v2 --model runs/1y/models/esc_gbt \\
          --score-from 2026-10-01 --idle-stop 30
  LOCAL=1 python src/06b_stream_v2.py --source dir --input runs/1y/stream_in_v2 --model ... --once
--score-from: bu tarihten önceki olaylar sadece durumu ısıtmak için işlenir (sayfa/kişi geçmişi), uyarı üretilmez.
Çıktı: DATA_DIR/stream_out_v2/alerts.parquet, results/stream_v2_metrics.csv
"""
import argparse
import bisect
import collections
import csv
import datetime as dt
import math
import os
import re
import time

import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.sql import types as T

import common as C

VAND_TAGS = {"huggle", "AntiVandal script", "WikiShield script", "CVPI"}
VAND_RE = re.compile(r"(vandal|\brvv\b|\brv ?v\b|spam|test edit|nonsense|non-?constructive|\bsock|"
                     r"block evasion|\bLTA\b|WP:BMB|WP:DENY|gibberish)", re.I)
GOOD_RE = re.compile(r"(good ?faith|\bAGF\b)", re.I)
TALK_RE = re.compile(r"talk|discuss|consensus|\bTP\b|\bRFC\b", re.I)
SRC_RE = re.compile(r"source|cite|citation|reliable|\bRS\b|unsourced|verif", re.I)
BLP_RE = re.compile(r"\bBLP\b|living person", re.I)
POV_RE = re.compile(r"\bN?POV\b|neutral|bias|propaganda", re.I)
FEATS = ["n_reverts_sofar", "n_users_sofar", "dur_sofar_h", "log_secs_to_revert",
         "log_rr_revcount", "log_rd_revcount", "log_rr_age", "log_rd_age", "rr_temp_i", "rd_temp_i",
         "rr_extconf", "rr_rollbacker", "rr_sysop", "tool_undo", "tool_rollback", "tool_twinkle", "tool_manual",
         "com_talk", "com_source", "com_blp", "com_pov", "com_len", "log_abs_bytes", "hour", "dow",
         "log_page_reverts_7d", "log_page_reverts_30d", "page_wars_90d", "user_wars_90d_max", "user_wars_90d_sum"]
SCHEMA = T.StructType([
    T.StructField("page_id", T.LongType()), T.StructField("page_title", T.StringType()),
    T.StructField("revert_ts", T.StringType()), T.StructField("reverting_rev", T.LongType()),
    T.StructField("reverter", T.StringType()), T.StructField("reverted", T.StringType()),
    T.StructField("secs_to_revert", T.DoubleType()), T.StructField("rr_temp", T.BooleanType()),
    T.StructField("rd_temp", T.BooleanType()), T.StructField("rr_revcount", T.DoubleType()),
    T.StructField("rd_revcount", T.DoubleType()), T.StructField("rr_age_days", T.DoubleType()),
    T.StructField("rd_age_days", T.DoubleType()), T.StructField("rr_groups", T.StringType()),
    T.StructField("rr_tags", T.StringType()), T.StructField("rr_comment", T.StringType()),
    T.StructField("rd_bytes_diff", T.DoubleType()), T.StructField("ingest_ms", T.LongType()),
])
GAP = 24 * 3600
D7, D30, D90 = 7 * 86400, 30 * 86400, 90 * 86400


def lg(v):
    return math.log1p(max(float(v), 0.0)) if v is not None else 0.0


def is_vandal(r):
    tags = set((r["rr_tags"] or "").split(","))
    com = r["rr_comment"] or ""
    return bool((VAND_TAGS & tags) or VAND_RE.search(com)) and not GOOD_RE.search(com)


class Chain:
    __slots__ = ("cid", "start", "last", "rv", "rd", "revs", "users", "mutual", "war")

    def __init__(self, cid, ts):
        self.cid, self.start, self.last = cid, ts, ts
        self.rv, self.rd = collections.defaultdict(set), collections.defaultdict(set)
        self.revs, self.users = set(), set()
        self.mutual = None   # (tetik kaydı indeksi)
        self.war = None      # ilan zamanı


class Engine:
    def __init__(self, score_from_ts, k=2):
        self.k = k
        self.score_from = score_from_ts
        self.chain = {}                                   # page_id -> Chain
        self.page_hist = collections.defaultdict(list)    # page_id -> sıralı farklı revert zamanları
        self.page_wars = collections.defaultdict(list)    # page_id -> ilan zamanları
        self.user_wars = collections.defaultdict(dict)    # user -> {war_id: ilan zamanı}
        self.next_cid = 0
        self.triggers = []                                # ESC kayıtları
        self.wars = []                                    # WAR kayıtları
        self.pending = []                                 # bu batch'te skorlanacak tetikler

    def _count(self, lst, lo, hi):
        return bisect.bisect_left(lst, hi) - bisect.bisect_left(lst, lo)

    def process(self, r, now_ms):
        ts = r["_ts"]
        p = r["page_id"]
        ph = self.page_hist[p]
        if not ph or ph[-1] != ts:
            if ph and ts < ph[-1]:
                bisect.insort(ph, ts)
            else:
                ph.append(ts)
        if is_vandal(r):
            return
        c = self.chain.get(p)
        if c is None or ts - c.last > GAP:
            c = Chain(self.next_cid, ts)
            self.next_cid += 1
            self.chain[p] = c
        c.last = max(c.last, ts)
        u, v, rev = r["reverter"], r["reverted"], r["reverting_rev"]
        c.rv[u].add(rev)
        c.rd[v].add(rev)
        c.revs.add(rev)
        c.users.update((u, v))
        if c.war is not None:  # ilandan sonra katılanlar da o savaşın katılımcısı
            for x in (u, v):
                self.user_wars[x].setdefault((p, c.cid), c.war)
        scoring = ts >= self.score_from
        if c.mutual is None and any(min(len(c.rv[x]), len(c.rd[x])) >= 1 for x in (u, v)):
            c.mutual = len(self.triggers)
            feats = self._features(r, c, ts) if scoring else None
            self.triggers.append({"page_id": p, "page_title": r["page_title"], "cid": c.cid, "T": ts,
                                  "ingest_ms": r["ingest_ms"], "scored": scoring, "score": None,
                                  "war_ts": None, "feats": feats})
            if scoring:
                self.pending.append(c.mutual)
        if c.war is None and any(min(len(c.rv[x]), len(c.rd[x])) >= self.k for x in (u, v)):
            c.war = ts
            self.page_wars[p].append(ts)
            for x in c.users:
                self.user_wars[x][(p, c.cid)] = ts
            if c.mutual is not None:
                self.triggers[c.mutual]["war_ts"] = ts
            if scoring:
                self.wars.append({"type": "WAR", "page_id": p, "page_title": r["page_title"], "event_ts": ts,
                                  "score": None, "latency_ms": now_ms - (r["ingest_ms"] or now_ms)})

    def _features(self, r, c, T):
        g = r["rr_groups"] or ""
        tags = r["rr_tags"] or ""
        com = r["rr_comment"] or ""
        ph = self.page_hist[r["page_id"]]
        pw = self.page_wars[r["page_id"]]
        uw = [sum(1 for t in self.user_wars[x].values() if T - D90 <= t < T) for x in (r["reverter"], r["reverted"])]
        d = dt.datetime.fromtimestamp(T, dt.timezone.utc)
        return [
            len(c.revs), len(c.users), (T - c.start) / 3600.0, lg(r["secs_to_revert"]),
            lg(r["rr_revcount"]), lg(r["rd_revcount"]), lg(r["rr_age_days"]), lg(r["rd_age_days"]),
            int(bool(r["rr_temp"])), int(bool(r["rd_temp"])),
            int("extendedconfirmed" in g), int("rollbacker" in g), int("sysop" in g),
            int("mw-undo" in tags), int("mw-rollback" in tags), int("twinkle" in tags), int("mw-manual-revert" in tags),
            int(bool(TALK_RE.search(com))), int(bool(SRC_RE.search(com))), int(bool(BLP_RE.search(com))),
            int(bool(POV_RE.search(com))), float(len(com)), math.log1p(abs(r["rd_bytes_diff"] or 0.0)),
            float(d.hour), float((d.weekday() + 1) % 7 + 1),
            math.log1p(self._count(ph, T - D7, T)), math.log1p(self._count(ph, T - D30, T)),
            float(self._count(pw, T - D90, T)), float(max(uw)), float(sum(uw)),
        ]


def ap_score(y, s):
    o = np.argsort(-s, kind="stable")
    y = y[o]
    tp = np.cumsum(y)
    return float((tp / np.arange(1, len(y) + 1) * y).sum() / tp[-1]) if tp[-1] else float("nan")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "dir"], default="kafka")
    ap.add_argument("--input", default="runs/1y/stream_in_v2")
    ap.add_argument("--topic", default="reverts_v2")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--model", required=True)
    ap.add_argument("--score-from", required=True, help="YYYY-MM-DD; öncesi sadece ısınma")
    ap.add_argument("--risk-threshold", type=float, default=0.3)
    ap.add_argument("--trigger", default="2 seconds")
    ap.add_argument("--max-offsets", type=int, default=50000)
    ap.add_argument("--duration", type=int, default=900, help="Kafka modunda en fazla çalışma süresi (sn)")
    ap.add_argument("--idle-stop", type=int, default=30, help="veri geldikten sonra bu kadar sn boş kalınca dur")
    ap.add_argument("--once", action="store_true")
    a = ap.parse_args()

    pkgs = [C.kafka_package()] if a.source == "kafka" else None
    spark = C.get_spark("06b_stream_v2", extra_packages=pkgs)
    model = PipelineModel.load(a.model)
    score_from = int(dt.datetime.fromisoformat(a.score_from).replace(tzinfo=dt.timezone.utc).timestamp())
    eng = Engine(score_from)
    stats = {"rows": 0, "proc_s": 0.0, "batches": 0, "esc_alerts": [], "last_data": None}

    def handle(batch_df, batch_id):
        t0 = time.time()
        rows = [r.asDict() for r in batch_df.collect()]
        if not rows:
            return
        for r in rows:
            r["_ts"] = int(dt.datetime.strptime(r["revert_ts"], "%Y-%m-%d %H:%M:%S")
                           .replace(tzinfo=dt.timezone.utc).timestamp())
        rows.sort(key=lambda r: (r["_ts"], r["reverting_rev"]))
        now_ms = int(time.time() * 1000)
        for r in rows:
            eng.process(r, now_ms)
        if eng.pending:
            idx = eng.pending
            X = pd.DataFrame([eng.triggers[i]["feats"] for i in idx], columns=FEATS).astype(float)
            sdf = spark.createDataFrame(X.assign(_i=list(range(len(idx)))))
            pr = (model.transform(sdf).select("_i", vector_to_array("probability")[1].alias("s"))
                  .toPandas().sort_values("_i").s.values)
            done_ms = int(time.time() * 1000)
            for j, i in enumerate(idx):
                tr = eng.triggers[i]
                tr["score"] = float(pr[j])
                stats["esc_alerts"].append({"type": "ESC", "page_id": tr["page_id"], "page_title": tr["page_title"],
                                            "event_ts": tr["T"], "score": float(pr[j]),
                                            "latency_ms": done_ms - (tr["ingest_ms"] or done_ms)})
            eng.pending = []
        dur = time.time() - t0
        stats["rows"] += len(rows)
        stats["proc_s"] += dur
        stats["batches"] += 1
        stats["last_data"] = time.time()
        hi = sum(1 for e in stats["esc_alerts"] if e["score"] >= a.risk_threshold)
        print(f"  batch {batch_id}: {len(rows)} olay, {dur:.2f} sn | toplam ESC {len(stats['esc_alerts'])} "
              f"(yüksek risk {hi}), WAR {len(eng.wars)} | olay zamanı {rows[-1]['revert_ts']}", flush=True)

    if a.source == "kafka":
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
               .option("subscribe", a.topic).option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", str(a.max_offsets)).load())
        ev = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
    else:
        ev = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(a.input)
    cp = C.path("stream_out_v2", "_checkpoints", f"{a.source}_{int(time.time())}")
    trig = {"availableNow": True} if (a.source == "dir" and a.once) else {"processingTime": a.trigger}
    q = ev.writeStream.foreachBatch(handle).option("checkpointLocation", cp).trigger(**trig).start()
    t_start = time.time()
    if "availableNow" in trig:
        q.awaitTermination()
    else:
        while True:
            time.sleep(2)
            if time.time() - t_start > a.duration:
                break
            if stats["last_data"] and time.time() - stats["last_data"] > a.idle_stop:
                break
        q.stop()

    # ---- özet ----
    al = pd.DataFrame(stats["esc_alerts"] + eng.wars)
    os.makedirs(C.path("stream_out_v2"), exist_ok=True)
    if len(al):
        al.to_parquet(os.path.join(C.path("stream_out_v2"), "alerts.parquet"), index=False)
    thr = stats["rows"] / stats["proc_s"] if stats["proc_s"] else 0
    print(f"\nişlenen olay: {stats['rows']} | batch: {stats['batches']} | işleme hızı: {thr:.0f} olay/sn "
          f"(sadece batch işleme süresi)")
    res = {"ts": time.strftime("%Y-%m-%d %H:%M:%S"), "source": a.source, "events": stats["rows"],
           "throughput_eps": round(thr, 1)}
    for typ in ("ESC", "WAR"):
        x = al[al.type == typ] if len(al) else al
        if len(x):
            lat = x.latency_ms.values
            print(f"  {typ}: {len(x)} uyarı | gecikme ms: ort {lat.mean():.0f}, p50 {np.percentile(lat, 50):.0f}, "
                  f"p95 {np.percentile(lat, 95):.0f}, max {lat.max():.0f}" + ("  (dir modunda gecikme anlamsız)" if a.source == "dir" else ""))
            res[f"{typ.lower()}_alerts"] = len(x)
            res[f"{typ.lower()}_lat_p50_ms"] = round(float(np.percentile(lat, 50)))
            res[f"{typ.lower()}_lat_p95_ms"] = round(float(np.percentile(lat, 95)))
    # ESC skorlarının değerlendirmesi: aynı zincirde 24 saat içinde WAR geldi mi?
    trg = [t for t in eng.triggers if t["scored"] and t["score"] is not None]
    last_ts = max((t["T"] for t in trg), default=0)
    trg = [t for t in trg if t["T"] <= last_ts - 86400]  # sonucu tam gözlenemeyen son gün atılır
    if trg:
        y = np.array([int(t["war_ts"] is not None and 0 < t["war_ts"] - t["T"] <= 86400) for t in trg])
        s = np.array([t["score"] for t in trg])
        top = np.argsort(-s, kind="stable")[: max(1, len(s) // 20)]
        hi = s >= a.risk_threshold
        print(f"\nAkıştaki erken uyarı değerlendirmesi: {len(trg)} tetik, {int(y.sum())} dönüşen (taban {y.mean():.3f})")
        print(f"  AP: {ap_score(y, s):.3f} | en riskli %5 precision: {y[top].mean():.3f} | "
              f"yüksek risk (>= {a.risk_threshold}): {int(hi.sum())} uyarı, precision {y[hi].mean() if hi.any() else float('nan'):.3f}, "
              f"recall {y[hi].sum() / max(y.sum(), 1):.3f}")
        res.update(esc_eval_n=len(trg), esc_eval_pos=int(y.sum()), esc_ap=round(ap_score(y, s), 4),
                   esc_p_top5=round(float(y[top].mean()), 4))
        ex = sorted(trg, key=lambda t: -t["score"])[:10]
        print("  En yüksek riskli 10 tetik (sayfa, olay zamanı, skor, gerçekten dönüştü mü):")
        for t in ex:
            print(f"    {t['page_title'] or t['page_id']:<45s} {dt.datetime.fromtimestamp(t['T'], dt.timezone.utc):%Y-%m-%d %H:%M:%S}  "
                  f"{t['score']:.3f}  {'EVET' if (t['war_ts'] and 0 < t['war_ts'] - t['T'] <= 86400) else 'hayır'}")
    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    pth = os.path.join(C.RESULTS_DIR, "stream_v2_metrics.csv")
    new = not os.path.exists(pth)
    with open(pth, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=sorted(res), extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerow(res)
    print("yazıldı:", pth)


if __name__ == "__main__":
    main()
