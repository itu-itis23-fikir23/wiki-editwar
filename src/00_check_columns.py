"""Sütun adı listenizin (cols.txt) dosyayla uyuştuğunu kontrol eder.

Kullanım:
  python src/00_check_columns.py data/raw/2026-10.enwiki.2026-09.tsv.bz2
(COLS_FILE=... ile farklı bir sütun dosyası verebilirsiniz; varsayılan src/cols.txt)

Ne yapar:
  1) Dosyanın ilk satırındaki sütun sayısını sayar.
  2) cols.txt'deki isim sayısıyla karşılaştırır.
  3) Her alanın adını ve ilk satırdaki değerini yan yana basar -> gözle kontrol edin:
     wiki_db 'enwiki' olmalı, event_entity 'revision' gibi.
  4) Projenin ihtiyaç duyduğu sütunların listede olup olmadığını söyler.
"""
import bz2
import os
import sys

NEEDED = [
    "event_entity", "event_type", "event_timestamp", "event_user_id", "page_id",
    "revision_id", "revision_text_bytes_diff", "revision_is_identity_reverted",
    "revision_first_identity_reverting_revision_id", "revision_seconds_to_identity_revert",
    "revision_is_identity_revert", "event_user_is_bot_by",
]


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    f = sys.argv[1]
    cols_file = os.environ.get("COLS_FILE", "src/cols.txt")
    cols = [l.strip() for l in open(cols_file) if l.strip()]
    opener = bz2.open if f.endswith(".bz2") else open
    with opener(f, "rt") as fh:
        first = fh.readline().rstrip("\n").split("\t")
    print(f"dosyadaki sütun sayısı: {len(first)} | {cols_file} içindeki isim sayısı: {len(cols)}")
    if len(first) != len(cols):
        print("!! SAYILAR TUTMUYOR. Şema sayfasındaki liste bu snapshot'a ait değil ya da eksik kopyaladınız.")
    for i, v in enumerate(first):
        name = cols[i] if i < len(cols) else "???"
        print(f"{i + 1:3d}  {name:55s} {v[:50]!r}")
    missing = [c for c in NEEDED if c not in cols]
    print("\neksik gerekli sütunlar:", missing if missing else "yok")
    for c in ("event_user_text_historical", "event_user_text"):
        if c in cols:
            print("kullanıcı adı sütunu bulundu:", c)
            break
    else:
        print("!! kullanıcı adı sütunu (event_user_text_historical / event_user_text) yok; anonim editörler atılacak.")


if __name__ == "__main__":
    main()
