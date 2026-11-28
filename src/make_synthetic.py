"""SENTETİK test verisi üretir (gerçek Wikipedia verisi DEĞİLDİR).

Amaç: gerçek dump'ı indirmeden önce tüm hattın (Parquet -> revert -> edit war -> graf -> ML ->
Kafka/streaming) sizin bilgisayarınızda çalıştığını görmek.

Kullanım:
  python src/make_synthetic.py --days 60 --pages 400 --out data/raw
Çıktılar:
  data/raw/synthetic.tsv.bz2   (başlık satırı yok, gerçek dump gibi)
  data/cols_synthetic.txt      (sütun adları; COLS_FILE=data/cols_synthetic.txt ile kullanılır)
"""
import argparse
import bz2
import os
import random
from datetime import datetime, timedelta

COLS = [
    "wiki_db", "event_entity", "event_type", "event_timestamp",
    "event_user_id", "event_user_text_historical", "event_user_is_bot_by",
    "event_user_revision_count", "event_user_seconds_since_previous_revision",
    "page_id", "page_namespace_is_content_historical",
    "revision_id", "revision_text_bytes_diff", "revision_tags",
    "revision_is_identity_reverted", "revision_first_identity_reverting_revision_id",
    "revision_seconds_to_identity_revert", "revision_is_identity_revert",
]


def fmt(ts):
    return ts.strftime("%Y-%m-%d %H:%M:%S") + ".0"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=60)
    ap.add_argument("--pages", type=int, default=400)
    ap.add_argument("--users", type=int, default=250)
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--start", default="2026-08-01")
    a = ap.parse_args()
    rnd = random.Random(a.seed)
    start = datetime.fromisoformat(a.start)
    os.makedirs(a.out, exist_ok=True)

    users = [str(100000 + i) for i in range(a.users)]
    bots = set(rnd.sample(users, max(3, a.users // 30)))
    rows = []  # (ts, page, user, bytes, kind) ; kind: normal/vandal/war
    rev_counter = [1000000]

    def new_rev(ts, page, user, bytes_diff):
        rev_counter[0] += 1
        return {"id": rev_counter[0], "ts": ts, "page": page, "user": user,
                "bytes": bytes_diff, "reverted_by": None, "revert": False}

    all_revs = []
    for p in range(a.pages):
        page = 5000 + p
        active = rnd.random()  # sayfa popülerliği
        n_normal = int(a.days * (0.3 + 6 * active ** 2))
        revs = []
        for _ in range(n_normal):
            ts = start + timedelta(seconds=rnd.randint(0, a.days * 86400 - 1))
            revs.append(new_rev(ts, page, rnd.choice(users), rnd.randint(-300, 800)))
        # tek yönlü vandalizm temizliği
        for _ in range(int(active * 8)):
            ts = start + timedelta(seconds=rnd.randint(0, a.days * 86400 - 7200))
            vandal = rnd.choice(users)
            fixer = rnd.choice(users)
            if vandal == fixer:
                continue
            v = new_rev(ts, page, vandal, rnd.randint(-2000, 2000))
            f = new_rev(ts + timedelta(seconds=rnd.randint(30, 3600)), page, fixer, -v["bytes"])
            v["reverted_by"] = f
            f["revert"] = True
            revs += [v, f]
        # edit war bölümleri (bazı sayfalarda): öncesinde artan hareketlilik
        if rnd.random() < 0.18:
            for _ in range(rnd.choice([1, 1, 2, 3])):
                day = rnd.randint(4, a.days - 2)
                ua, ub = rnd.sample(users, 2)
                # savaş öncesi sinyal: 1-3 gün önce hareketlilik artışı
                for d in range(1, rnd.randint(2, 4)):
                    for _ in range(rnd.randint(2, 6)):
                        ts = start + timedelta(days=day - d, seconds=rnd.randint(0, 86399))
                        revs.append(new_rev(ts, page, rnd.choice([ua, ub, rnd.choice(users)]),
                                            rnd.randint(-500, 500)))
                t = start + timedelta(days=day, seconds=rnd.randint(0, 40000))
                seq = [new_rev(t, page, ua, rnd.randint(200, 900))]
                cur = ua
                for k in range(rnd.randint(3, 8)):
                    cur = ub if cur == ua else ua
                    t = t + timedelta(seconds=rnd.randint(60, 5000))
                    r = new_rev(t, page, cur, rnd.randint(-900, 900))
                    r["revert"] = True
                    seq[-1]["reverted_by"] = r
                    seq.append(r)
                revs += seq
        all_revs += revs

    all_revs.sort(key=lambda r: r["ts"])
    # revizyon id'lerini zamana göre yeniden ata (id artışı zamanla uyumlu olsun)
    for i, r in enumerate(all_revs):
        r["new_id"] = 1000000 + i + 1
    last_by_user = {}
    count_by_user = {}
    path = os.path.join(a.out, "synthetic.tsv.bz2")
    with bz2.open(path, "wt") as f:
        for r in all_revs:
            u = r["user"]
            count_by_user[u] = count_by_user.get(u, 0) + 1
            prev = last_by_user.get(u)
            since = "" if prev is None else str(int((r["ts"] - prev).total_seconds()))
            last_by_user[u] = r["ts"]
            rb = r["reverted_by"]
            is_rev = "true" if rb is not None else "false"
            first_rev_id = "" if rb is None else str(rb["new_id"])
            secs = "" if rb is None else str(int((rb["ts"] - r["ts"]).total_seconds()))
            bot = "array(name)" if u in bots else "array()"
            tags = "array(mw-reverted)" if rb is not None else "array()"
            if r["revert"]:
                tags = "array(mw-manual-revert)"
            vals = ["enwiki", "revision", "create", fmt(r["ts"]), u, "User" + u, bot,
                    str(count_by_user[u]), since, str(r["page"]), "true",
                    str(r["new_id"]), str(r["bytes"]), tags, is_rev, first_rev_id, secs,
                    "true" if r["revert"] else "false"]
            f.write("\t".join(vals) + "\n")
        # gerçek dump'taki gibi revision dışı satırlar (filtrelenmeli)
        for i in range(200):
            vals = ["enwiki", "user", "create", fmt(start)] + [""] * (len(COLS) - 4)
            f.write("\t".join(vals) + "\n")
    with open(os.path.join(os.path.dirname(a.out.rstrip("/")) or ".", "cols_synthetic.txt"), "w") as f:
        f.write("\n".join(COLS) + "\n")
    print(f"yazıldı: {path} ({len(all_revs)} revizyon), sütun sayısı {len(COLS)}")


if __name__ == "__main__":
    main()
