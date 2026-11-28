"""Aynı revert self-join işini TEK MAKİNEDE Pandas ile yapar (karşılaştırma için baseline).

Kullanım:
  SIZE_LABEL=1month python src/09_pandas_baseline.py             # Parquet'ten (adil: anonim kullanıcılar dahil)
  SIZE_LABEL=1month python src/09_pandas_baseline.py --from-raw  # Ham TSV.bz2'den (TSV vs Parquet + OOM testi)

Not: 3+ ay veride RAM'e sığmayabilir -> MemoryError almanız da bir BULGUDUR (rapora yazın).
"""
import argparse
import glob
import os
import time

try:
    import resource
except ImportError:
    resource = None

import pandas as pd

import common as C


def peak_rss_mb():
    if resource is None or not hasattr(resource, "getrusage"):
        return None
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)


def load_parquet_df():
    p = C.path("parquet", "revisions")
    # Mevcut sütunları güvenli oku (sentetik/gerçek uyumu)
    import pyarrow.parquet as pq

    avail = set(pq.ParquetDataset(p).schema.names)
    want = [
        "page_id",
        "revision_id",
        "event_user_id",
        "event_user_text_historical",
        "event_user_text",
        "revision_is_identity_reverted",
        "revision_first_identity_reverting_revision_id",
        "revision_seconds_to_identity_revert",
    ]
    cols = [c for c in want if c in avail]
    return pd.read_parquet(p, columns=cols)


def load_raw_tsv_df():
    cols_file = os.environ.get("COLS_FILE", "src/cols.txt")
    all_cols = [l.strip() for l in open(cols_file) if l.strip()]
    want = {
        "event_entity",
        "event_type",
        "page_id",
        "page_namespace",
        "revision_id",
        "event_user_id",
        "event_user_text_historical",
        "revision_is_identity_reverted",
        "revision_first_identity_reverting_revision_id",
        "revision_seconds_to_identity_revert",
    }
    use_idx = [i for i, c in enumerate(all_cols) if c in want]
    use_names = [all_cols[i] for i in use_idx]
    files = sorted(glob.glob(os.environ.get("RAW_GLOB", C.path("raw", "*.tsv.bz2"))))
    if not files:
        raise FileNotFoundError("Ham .tsv.bz2 dosyası bulunamadı.")

    frames = []
    ns = os.environ.get("NAMESPACES", "0")
    ns_set = set(ns.split(",")) if ns != "all" else None
    for fpath in files:
        d = pd.read_csv(
            fpath,
            sep="\t",
            header=None,
            usecols=use_idx,
            names=use_names,
            quoting=3,
            na_values=[""],
            low_memory=False,
        )
        d = d[(d["event_entity"] == "revision") & (d["event_type"] == "create")]
        if ns_set is not None and "page_namespace" in d.columns:
            d = d[d["page_namespace"].astype(str).isin(ns_set)]
        frames.append(d)
    df = pd.concat(frames, ignore_index=True)
    df["revision_is_identity_reverted"] = df["revision_is_identity_reverted"].astype(str).str.lower() == "true"
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-raw", action="store_true", help="Ham .tsv.bz2 dosyalarından oku (TSV vs Parquet testi).")
    a = ap.parse_args()

    max_secs = int(os.environ.get("MAX_REVERT_SECS", str(7 * 86400)))
    t0 = time.time()
    try:
        df = load_raw_tsv_df() if a.from_raw else load_parquet_df()

        # Spark 03_reverts.py ile birebir aynı ukey (kayıtlı ID, anonimse kullanıcı adı/IP)
        name_col = (
            "event_user_text_historical"
            if "event_user_text_historical" in df.columns
            else ("event_user_text" if "event_user_text" in df.columns else None)
        )
        uid_str = df["event_user_id"].astype("Int64").astype(str).where(df["event_user_id"].notna(), None)
        df["ukey"] = uid_str.fillna(df[name_col]) if name_col else uid_str
        df = df[df["ukey"].notna()]

        reverted_mask = (
            df["revision_is_identity_reverted"].fillna(False)
            & df["revision_first_identity_reverting_revision_id"].notna()
        )
        if max_secs > 0 and "revision_seconds_to_identity_revert" in df.columns:
            reverted_mask = reverted_mask & (df["revision_seconds_to_identity_revert"] <= max_secs)

        r = df.loc[reverted_mask, ["page_id", "revision_first_identity_reverting_revision_id", "ukey"]]
        rv = df[["page_id", "revision_id", "ukey"]]
        m = r.merge(
            rv,
            left_on=["page_id", "revision_first_identity_reverting_revision_id"],
            right_on=["page_id", "revision_id"],
            suffixes=("", "_rv"),
        )
        m = m[m["ukey"] != m["ukey_rv"]]
        n = len(m)
        rss = peak_rss_mb()
        note = f"peak_rss_mb={rss}" if rss is not None else ""
    except MemoryError:
        n, note = -1, "MemoryError"

    sec = time.time() - t0
    mode = "pandas-raw-tsv" if a.from_raw else "pandas-parquet"
    print(f"revert sayısı ({mode}): {n} | süre: {sec:.2f}s | {note}")
    C.log_bench("revert_selfjoin", mode, os.environ.get("SIZE_LABEL", "1month"), sec, note)


if __name__ == "__main__":
    main()
