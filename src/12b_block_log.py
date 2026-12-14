"""Dışsal veri: Wikipedia engelleme kaydı (block log), engelleme sebepleriyle birlikte.

MediaWiki History dump'ında engelleme olayları var ama sebep (yorum) alanı boş geliyor; bu yüzden
sebepleri Wikipedia API'sinden (list=logevents, letype=block) alıyoruz. Her engellemeden:
  ts, target (engellenen kullanıcı adı / geçici hesap / IP), admin, action (block/reblock),
  reason (yöneticinin yazdığı sebep), duration, sitewide (tüm sitede mi), partial_pages (kısmi
  engelse engellendiği sayfalar, | ile), reason_class
Sebep sınıfları (ilk eşleşen): editwar, sock, spam, vandal, disrupt, username, filter, other.

Kavga tanımı v2'de iki kullanım:
  1. Vandalizm ayrımı: geri alınan hesap kısa süre içinde vandal/spam/sock sebebiyle engellendiyse
     o revert vandalizm temizliğiydi.
  2. Doğrulama: "edit warring / 3RR" sebebiyle engellenen herkes (AN3'e gelmeyenler dahil).

Kullanım (internet gerekir, sadece standart kütüphane):
  python src/12b_block_log.py --from 2025-11-25 --to 2026-12-10 --out reference/block_log.csv
"""
import argparse
import csv
import json
import os
import re
import time
import urllib.parse
import urllib.request
from collections import Counter

API = "https://en.wikipedia.org/w/api.php"
UA = {"User-Agent": "wiki-editwar-course-project/1.0 (ITU YZV411E; contact via GitHub)"}

CLASSES = [
    ("editwar", r"edit[ -]?war|\b3rr\b|\b1rr\b|three[- ]revert|revert[ -]?war|WP:EW\b|uw-ewblock|uw-3block|uw-aeblock"),
    ("sock", r"sock|block evasion|evading|\bLTA\b|long[- ]term abuse|checkuser|WP:EVADE|ipevadeblock|uw-sockblock|proxy|colocation|webhost"),
    ("spam", r"spam|advertis|promotion|promotional|WP:PROMO|uw-soablock|uw-sblock|paid|COI"),
    ("vandal", r"vandal|WP:VOA|uw-vblock|uw-voablock"),
    ("disrupt", r"disrupt|NOTHERE|not here to|harass|personal attack|WP:NPA|incivil|BLP|competence|WP:CIR|troll|hounding|uw-disruptblock|uw-npblock|uw-hblock|abusive"),
    ("username", r"username|uw-ublock|uw-uhblock|uw-softerblock"),
    ("filter", r"edit filter|abuse filter"),
]
CLASSES = [(n, re.compile(rx, re.I)) for n, rx in CLASSES]


def get(params):
    params = dict(params, format="json", maxlag=5)
    url = API + "?" + urllib.parse.urlencode(params)
    for attempt in range(8):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
                d = json.loads(r.read().decode("utf-8"))
            if "error" in d and d["error"].get("code") == "maxlag":
                time.sleep(5)
                continue
            return d
        except Exception as ex:
            wait = 5 * (attempt + 1)
            print(f"  tekrar deneniyor ({wait}s sonra): {ex}")
            time.sleep(wait)
    raise RuntimeError("API'ye ulaşılamadı")


def classify(reason):
    for name, rx in CLASSES:
        if rx.search(reason or ""):
            return name
    return "other"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="date_from", required=True)
    ap.add_argument("--to", dest="date_to", required=True)
    ap.add_argument("--out", default="reference/block_log.csv")
    a = ap.parse_args()

    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    fields = ["ts", "target", "admin", "action", "reason", "duration", "sitewide", "partial_pages", "reason_class"]
    n, cls_count, cont = 0, Counter(), {}
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        while True:
            d = get({"action": "query", "list": "logevents", "letype": "block",
                     "lestart": a.date_from + "T00:00:00Z", "leend": a.date_to + "T23:59:59Z",
                     "ledir": "newer", "lelimit": 500,
                     "leprop": "title|timestamp|comment|details|user|type", **cont})
            for e in d.get("query", {}).get("logevents", []):
                if e.get("action") not in ("block", "reblock"):
                    continue
                p = e.get("params", {})
                pages = [r.get("page_title", "") for r in p.get("restrictions", {}).get("pages", [])
                         if r.get("page_ns", 0) == 0]
                reason = e.get("comment", "") or ""
                row = {
                    "ts": e.get("timestamp", "").replace("T", " ").replace("Z", ""),
                    "target": (e.get("title", "") or "").split(":", 1)[-1],
                    "admin": e.get("user", ""), "action": e.get("action", ""),
                    "reason": reason[:300], "duration": p.get("duration", ""),
                    "sitewide": "sitewide" in p,
                    "partial_pages": "|".join(t.replace(" ", "_") for t in pages),
                    "reason_class": classify(reason),
                }
                w.writerow(row)
                n += 1
                cls_count[row["reason_class"]] += 1
            if "continue" not in d:
                break
            cont = d["continue"]
            last = d["query"]["logevents"][-1]["timestamp"] if d["query"]["logevents"] else ""
            print(f"  {n} engelleme okundu (son: {last[:10]})", flush=True)
            time.sleep(1)
    print(f"yazıldı: {a.out} | {n} engelleme")
    print("sebep dağılımı:", dict(cls_count.most_common()))


if __name__ == "__main__":
    main()
