"""Dışsal doğrulama verisi: Wikipedia'nın edit warring şikâyet panosu (WP:AN3) arşivleri.

Wikipedia'da edit war yapan biri "Administrators' noticeboard/Edit warring" sayfasına şikâyet
edilir; yöneticiler inceleyip sonuç yazar (Blocked, Page protected, No violation ...).
Bu sayfanın arşivleri, belirli bir tarihte belirli bir sayfada edit war olduğuna dair
insan tarafından onaylanmış en iyi kamuya açık kaynak. Her şikâyetten şunları çıkarırız:
  archive, report_ts (bölümdeki en erken imza/diff zamanı), last_ts, page_title,
  reported_user, result (başlıktaki "Result: ..."), result_class, revert_rev_ids

Kullanım (internet gerekir, sadece standart kütüphane kullanır):
  python src/12_an3_groundtruth.py --from 2025-11-25 --to 2026-12-05 --out reference/an3_reports.csv
"""
import argparse
import csv
import datetime as dt
import json
import re
import time
import urllib.parse
import urllib.request

API = "https://en.wikipedia.org/w/api.php"
UA = {"User-Agent": "wiki-editwar-course-project/1.0 (ITU YZV411E; contact via GitHub)"}
PREFIX = "Administrators' noticeboard/3RRArchive"
LIVE = "Wikipedia:Administrators' noticeboard/Edit warring"

TS_RE = re.compile(r"(\d{1,2}):(\d{2}), (\d{1,2}) ([A-Z][a-z]+) (\d{4}) \(UTC\)")
MONTHS = {m: i for i, m in enumerate(
    ["January", "February", "March", "April", "May", "June", "July", "August",
     "September", "October", "November", "December"], 1)}
PAGE_TPL_RE = re.compile(r"\{\{\s*(?:pagelinks|pagelinks2|la|lat|article|al|pl)\s*\|\s*(?:1=)?([^}|]+)", re.I)
LINK_RE = re.compile(r"\[\[:?([^\]|#]+)")
USER_TPL_RE = re.compile(r"\{\{\s*(?:userlinks|user-links|vandal|ipvandal|user5|userlinks2)\s*\|\s*(?:1=)?([^}|]+)", re.I)
REV_RE = re.compile(r"(?:oldid=|diff=|diff2\s*\|\s*|Special:Diff/)(\d{6,})")


def get(params):
    params = dict(params, format="json")
    url = API + "?" + urllib.parse.urlencode(params)
    for attempt in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as ex:  # ağ hatası: kısa bekle, tekrar dene
            print("  tekrar deneniyor:", ex)
            time.sleep(3 * (attempt + 1))
    raise RuntimeError("API'ye ulaşılamadı: " + url)


def list_archives():
    titles, cont = [], {}
    while True:
        d = get({"action": "query", "list": "allpages", "apnamespace": 4,
                 "apprefix": PREFIX, "aplimit": 500, **cont})
        titles += [p["title"] for p in d["query"]["allpages"]]
        if "continue" not in d:
            break
        cont = d["continue"]
    nums = []
    for t in titles:
        m = re.search(r"3RRArchive(\d+)$", t)
        if m:
            nums.append((int(m.group(1)), t))
    return sorted(nums, reverse=True)


def wikitext(title):
    d = get({"action": "query", "prop": "revisions", "rvprop": "content", "rvslots": "main",
             "titles": title, "formatversion": 2})
    page = d["query"]["pages"][0]
    if "revisions" not in page:
        return ""
    return page["revisions"][0]["slots"]["main"]["content"]


def parse_ts(text):
    out = []
    for hh, mm, dd, mon, yy in TS_RE.findall(text):
        if mon in MONTHS:
            try:
                out.append(dt.datetime(int(yy), MONTHS[mon], int(dd), int(hh), int(mm)))
            except ValueError:
                pass
    return out


def norm_title(t):
    t = urllib.parse.unquote(t).strip().replace(" ", "_")
    return t[:1].upper() + t[1:] if t else t


def classify(result):
    r = result.lower()
    if not r:
        return "open"
    if "protect" in r:
        return "protected"
    if "block" in r:
        return "blocked"
    if "warn" in r:
        return "warned"
    if "no violation" in r or "declined" in r or "not a violation" in r:
        return "no_violation"
    if "stale" in r:
        return "stale"
    if "withdrawn" in r or "moot" in r or "closed" in r:
        return "closed"
    return "other"


def parse_reports(text, archive):
    rows = []
    parts = re.split(r"(?m)^==(?!=)\s*(.*?)\s*==\s*$", text)
    for i in range(1, len(parts) - 1, 2):
        head, body = parts[i], parts[i + 1]
        if "reported by" not in head.lower():
            continue
        m = re.search(r"\(\s*Result\s*:\s*(.*?)\)\s*$", head, re.I)
        result = m.group(1).strip() if m else ""
        user = ""
        mu = re.search(r"\[\[\s*User:([^\]|]+)", head)
        if mu:
            user = mu.group(1).strip()
        mut = USER_TPL_RE.search(body)
        if mut:
            user = mut.group(1).strip()

        pages = []
        mp = re.search(r"'''\s*Pages?\s*:?\s*'''\s*:?(.*)", body)
        if mp:
            line = mp.group(1)
            pages = [p.strip() for p in PAGE_TPL_RE.findall(line)]
            if not pages:
                pages = [p.strip() for p in LINK_RE.findall(line)
                         if not p.lower().startswith(("user", "special", "wp:", "wikipedia:"))]
        if not pages:
            continue

        revs = []
        md = re.search(r"Diffs? of the user'?s reverts:?'*(.*?)(?:\n'''|\Z)", body, re.S | re.I)
        if md:
            revs = REV_RE.findall(md.group(1))

        ts = parse_ts(body)
        first = min(ts).isoformat(sep=" ") if ts else ""
        last = max(ts).isoformat(sep=" ") if ts else ""
        for p in pages:
            if ":" in p.split("/")[0] and p.split(":")[0].lower() in (
                    "talk", "user", "user talk", "wikipedia", "template", "category", "draft", "portal"):
                ns0 = False
            else:
                ns0 = True
            rows.append({
                "archive": archive, "report_ts": first, "last_ts": last,
                "page_title": norm_title(p), "ns0": ns0, "reported_user": user,
                "result": result, "result_class": classify(result),
                "revert_rev_ids": "|".join(dict.fromkeys(revs)),
            })
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="date_from", required=True)
    ap.add_argument("--to", dest="date_to", required=True)
    ap.add_argument("--out", default="reference/an3_reports.csv")
    a = ap.parse_args()
    d_from = dt.datetime.fromisoformat(a.date_from)
    d_to = dt.datetime.fromisoformat(a.date_to)

    archives = list_archives()
    print(f"{len(archives)} arşiv bulundu, en yenisi: {archives[0][1] if archives else '-'}")
    rows = []
    sources = [(None, LIVE)] + archives
    older_streak = 0
    for num, title in sources:
        text = wikitext(title)
        rs = parse_reports(text, num if num is not None else "live")
        dates = [dt.datetime.fromisoformat(r["report_ts"]) for r in rs if r["report_ts"]]
        keep = [r for r in rs if r["report_ts"]
                and d_from <= dt.datetime.fromisoformat(r["report_ts"]) <= d_to]
        rows += keep
        print(f"  {title}: {len(rs)} şikâyet, aralıkta {len(keep)}"
              + (f" ({min(dates):%Y-%m-%d} .. {max(dates):%Y-%m-%d})" if dates else ""))
        if dates and max(dates) < d_from:
            older_streak += 1
            if older_streak >= 2:  # iki arşiv üst üste tamamen eskiyse dur
                break
        else:
            older_streak = 0
        time.sleep(0.5)

    seen, uniq = set(), []
    for r in rows:  # aynı şikâyet hem canlı sayfada hem arşivde olabilir
        k = (r["page_title"], r["reported_user"], r["report_ts"])
        if k not in seen:
            seen.add(k)
            uniq.append(r)
    import os
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(uniq[0].keys()) if uniq else ["page_title"])
        w.writeheader()
        w.writerows(uniq)
    from collections import Counter
    print(f"yazıldı: {a.out} | {len(uniq)} satır | {len({r['page_title'] for r in uniq})} farklı sayfa")
    print("sonuç dağılımı:", dict(Counter(r["result_class"] for r in uniq)))


if __name__ == "__main__":
    main()
