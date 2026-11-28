"""Adım 5: Revert tablosu (self-join): 'kim kimin düzenlemesini geri aldı'.

Kullanım: LOCAL=1 python src/03_reverts.py
Çıktı  : data/parquet/reverts
Sütunlar: page_id, revert_ts, reverter, reverted, reverted_rev, reverting_rev, secs_to_revert,
          reverter_is_bot, reverted_is_bot

Kullanıcı anahtarı (ukey): kayıtlıysa user id, anonimse kullanıcı adı (IP). Böylece anonim
editörlerin kavgaları da yakalanır. Self-revert (kişinin kendi düzenlemesini geri alması) atılır.
"""
import os

from pyspark.sql import functions as F

import common as C


def main():
    spark = C.get_spark("03_reverts")
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    rev = C.add_ukey(rev, rev.columns)
    if "event_user_is_bot_by" in rev.columns:
        rev = rev.withColumn("is_bot", C.is_bot_expr())
    else:
        rev = rev.withColumn("is_bot", F.lit(False))
    # sadece join için gereken sütunlar (shuffle'ı hafifletir)
    base = rev.select("page_id", "revision_id", "event_timestamp", "ukey", "is_bot",
                      "revision_is_identity_reverted",
                      "revision_first_identity_reverting_revision_id",
                      "revision_seconds_to_identity_revert")
    max_secs = int(os.environ.get("MAX_REVERT_SECS", str(7 * 86400)))
    cond = ("revision_is_identity_reverted AND ukey IS NOT NULL "
            "AND revision_first_identity_reverting_revision_id IS NOT NULL")
    if max_secs > 0:
        cond += f" AND revision_seconds_to_identity_revert <= {max_secs}"
    r = base.filter(cond).alias("r")
    rv = base.filter("ukey IS NOT NULL").alias("rv")
    with C.Timer() as t:
        reverts = (r.join(rv, (F.col("r.page_id") == F.col("rv.page_id")) &
                          (F.col("r.revision_first_identity_reverting_revision_id") == F.col("rv.revision_id")))
                   .where(F.col("r.ukey") != F.col("rv.ukey"))
                   .select(F.col("r.page_id").alias("page_id"),
                           F.col("rv.event_timestamp").alias("revert_ts"),
                           F.col("rv.ukey").alias("reverter"),
                           F.col("r.ukey").alias("reverted"),
                           F.col("r.revision_id").alias("reverted_rev"),
                           F.col("rv.revision_id").alias("reverting_rev"),
                           F.col("r.revision_seconds_to_identity_revert").alias("secs_to_revert"),
                           F.col("rv.is_bot").alias("reverter_is_bot"),
                           F.col("r.is_bot").alias("reverted_is_bot")))
        reverts.write.mode("overwrite").parquet(C.path("parquet", "reverts"))
    n = spark.read.parquet(C.path("parquet", "reverts")).count()
    print("revert sayısı:", n)
    C.log_bench("revert_selfjoin", os.environ.get("MODE_LABEL", "spark-local"),
                os.environ.get("SIZE_LABEL", "1month"), t.seconds)


if __name__ == "__main__":
    main()
