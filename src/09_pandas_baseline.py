"""Aynı revert self-join işini TEK MAKİNEDE Pandas ile yapar (karşılaştırma için baseline).

Kullanım: SIZE_LABEL=1month python src/09_pandas_baseline.py
Not: 3+ ay veride RAM'e sığmayabilir -> MemoryError almanız da bir BULGUDUR (rapora yazın, 'sığmadı' diye).
"""
import os
import time

import pandas as pd

import common as C


def main():
    cols = ["page_id", "revision_id", "event_user_id", "revision_is_identity_reverted",
            "revision_first_identity_reverting_revision_id"]
    t0 = time.time()
    try:
        df = pd.read_parquet(C.path("parquet", "revisions"), columns=cols)
        df = df[df.event_user_id.notna()]
        r = df[df.revision_is_identity_reverted.fillna(False) &
               df.revision_first_identity_reverting_revision_id.notna()]
        m = r.merge(df, left_on=["page_id", "revision_first_identity_reverting_revision_id"],
                    right_on=["page_id", "revision_id"], suffixes=("", "_rv"))
        m = m[m.event_user_id != m.event_user_id_rv]
        n = len(m)
        note = ""
    except MemoryError:
        n, note = -1, "MemoryError"
    sec = time.time() - t0
    print("revert sayısı (pandas):", n)
    C.log_bench("revert_selfjoin", "pandas", os.environ.get("SIZE_LABEL", "1month"), sec, note)


if __name__ == "__main__":
    main()
