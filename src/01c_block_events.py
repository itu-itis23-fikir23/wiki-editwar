"""Adım 3c: kullanıcı engelleme (block) olayları ve engelleme sebepleri.

MediaWiki geçmişinde sadece düzenlemeler değil, kullanıcı olayları da var. Bir yönetici
birini engellediğinde (event_entity='user', event_type='alterblocks') sebebi event_comment'e
yazılıyor. Bu dosya o olayları okur ve sebebi sınıflandırır:
  editwar  : edit warring, 3RR, 1RR, revert warring
  vandal   : vandalism, vandalism-only account
  spam     : spam, advertising, promotional
  sock     : sockpuppetry, block evasion, LTA
  disrupt  : disruptive editing, NOTHERE, harassment, personal attacks
  other    : diğer (sebep yok, kullanıcı adı, otomatik...)
  unblock  : engelin kaldırılması / kısaltılması (blok listesi boşalan olay)

Kavga tanımı v2'nin iki kullanımı için:
  1. Vandalizm ayrımı: geri alınan hesap kısa süre sonra vandal/spam/sock sebebiyle engellendiyse
     o revert büyük ihtimalle vandalizm temizliğiydi.
  2. Doğrulama: "edit warring" sebebiyle engellenen herkes (AN3'e hiç gelmeyenler dahil).

Kullanım:
  LOCAL=1 DATA_DIR=runs/1y python src/01c_block_events.py [--export DIR]
Çıktı : DATA_DIR/parquet/block_events (ts, target_id, target_text, target_temp, admin, reason,
        blocks_after, reason_class)
"""
import argparse
import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

import common as C

COLS_FILE = os.environ.get("COLS_FILE", "src/cols.txt")
RAW_GLOB = os.environ.get("RAW_GLOB", C.path("raw", "*.tsv.bz2"))

CLASSES = [  # sıra önemli: ilk eşleşen sınıf
    ("editwar", r"(?i)(edit[ -]?war|\b3rr\b|\b1rr\b|three[- ]revert|revert[ -]?war|WP:EW\b|WP:3RR)"),
    ("sock", r"(?i)(sock|block evasion|evading|\bLTA\b|long[- ]term abuse|checkuser|WP:EVADE)"),
    ("spam", r"(?i)(spam|advertis|promotion|WP:PROMO|link ?spam)"),
    ("vandal", r"(?i)(vandal|WP:VOA|WP:VAND)"),
    ("disrupt", r"(?i)(disrupt|NOTHERE|not here to|harass|personal attack|WP:NPA|incivil|BLP|"
                r"competence|WP:CIR|troll|hounding)"),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--export", default=None)
    a = ap.parse_args()
    cols = [l.strip() for l in open(COLS_FILE) if l.strip()]
    spark = C.get_spark("01c_block_events")
    schema = T.StructType([T.StructField(c, T.StringType()) for c in cols])
    df = (spark.read.option("sep", "\t").option("header", "false")
          .option("quote", "\u0000").option("escape", "\u0000").option("nullValue", "")
          .schema(schema).csv(RAW_GLOB))
    df = df.filter((F.col("event_entity") == "user") & (F.col("event_type") == "alterblocks"))

    def c(name):
        return F.col(name) if name in df.columns else F.lit(None).cast("string")

    blocks_after = F.trim(F.coalesce(c("user_blocks_historical"), F.lit("")))
    reason = F.coalesce(c("event_comment"), F.lit(""))
    cls = F.when((blocks_after == "") | (blocks_after == "array()"), F.lit("unblock"))
    for name, rx in CLASSES:
        cls = cls.when(reason.rlike(rx), F.lit(name))
    cls = cls.otherwise(F.lit("other"))

    out = df.select(
        F.to_timestamp("event_timestamp").alias("ts"),
        c("user_id").alias("target_id"),
        F.coalesce(c("user_text_historical"), c("user_text")).alias("target_text"),
        (c("user_is_temporary") == "true").alias("target_temp"),
        F.coalesce(c("event_user_text_historical"), c("event_user_text")).alias("admin"),
        F.substring(reason, 1, 300).alias("reason"),
        blocks_after.alias("blocks_after"),
        cls.alias("reason_class"),
    )
    out.write.mode("overwrite").parquet(C.path("parquet", "block_events"))
    be = spark.read.parquet(C.path("parquet", "block_events"))
    print("engelleme olayı:", be.count())
    be.groupBy("reason_class").count().orderBy(F.desc("count")).show()
    print("Örnek sebepler (sınıf başına 4):")
    for name, _ in CLASSES + [("other", ""), ("unblock", "")]:
        for r in be.filter(F.col("reason_class") == name).limit(4).collect():
            print(f"  [{name}] {r['reason'][:110]!r} | blok: {r['blocks_after'][:40]!r}")
    if a.export:
        dst = os.path.join(os.path.abspath(a.export), "block_events")
        be.coalesce(1).write.mode("overwrite").parquet("file://" + dst)
        print("dışa aktarıldı:", dst)


if __name__ == "__main__":
    main()
