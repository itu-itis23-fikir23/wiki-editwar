"""Adım 5: Revert tablosu (self-join): 'kim kimin düzenlemesini geri aldı'.

Kullanım:
  LOCAL=1 python src/03_reverts.py                  # normal partitioned Parquet
  LOCAL=1 python src/03_reverts.py --bucketed       # co-located shuffle-free self-join (revisions_bucketed)

Çıktı  : data/parquet/reverts
Sütunlar: page_id, page_title (varsa), revert_ts, reverter, reverted, reverted_rev,
          reverting_rev, secs_to_revert, reverter_is_bot, reverted_is_bot

Kullanıcı anahtarı (ukey): kayıtlıysa user id, anonimse kullanıcı adı (IP / temp account).
Self-revert (kişinin kendi düzenlemesini geri alması) atılır.
"""
import argparse
import os

from pyspark.sql import functions as F

import common as C


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--bucketed",
        action="store_true",
        default=os.environ.get("USE_BUCKETED", "0") == "1",
        help="revisions_bucketed tablosundan co-located (shuffle-free) self-join çalıştır.",
    )
    ap.add_argument(
        "--disable-broadcast",
        action="store_true",
        default=True,
        help="Broadcast yerine gerçek SortMergeJoin / co-located bucketed join kullan.",
    )
    a = ap.parse_args()

    spark = C.get_spark(
        "03_reverts",
        enable_hive=a.bucketed,
        disable_broadcast=a.disable_broadcast,
    )

    if a.bucketed and spark.catalog.tableExists("revisions_bucketed"):
        rev = spark.table("revisions_bucketed")
        source_tag = "bucketed"
    else:
        rev = spark.read.parquet(C.path("parquet", "revisions"))
        source_tag = "plain-parquet"

    rev = C.add_ukey(rev, rev.columns)
    rev = rev.withColumn("is_bot", C.is_bot_expr(rev.columns))

    has_title = "page_title" in rev.columns or "page_title_historical" in rev.columns
    if has_title:
        title_cols = [c for c in ("page_title", "page_title_historical") if c in rev.columns]
        rev = rev.withColumn("page_title_norm", F.coalesce(*[F.col(c) for c in title_cols]))

    base_cols = [
        "page_id",
        "revision_id",
        "event_timestamp",
        "ukey",
        "is_bot",
        "revision_is_identity_reverted",
        "revision_first_identity_reverting_revision_id",
        "revision_seconds_to_identity_revert",
    ]
    if has_title:
        base_cols.append("page_title_norm")
    base = rev.select(*base_cols)

    max_secs = int(os.environ.get("MAX_REVERT_SECS", str(7 * 86400)))
    cond = (
        "revision_is_identity_reverted AND ukey IS NOT NULL "
        "AND revision_first_identity_reverting_revision_id IS NOT NULL"
    )
    if max_secs > 0:
        cond += f" AND revision_seconds_to_identity_revert <= {max_secs}"

    r = base.filter(cond).alias("r")
    rv = base.filter("ukey IS NOT NULL").alias("rv")

    select_cols = [
        F.col("r.page_id").alias("page_id"),
        F.col("rv.event_timestamp").alias("revert_ts"),
        F.col("rv.ukey").alias("reverter"),
        F.col("r.ukey").alias("reverted"),
        F.col("r.revision_id").alias("reverted_rev"),
        F.col("rv.revision_id").alias("reverting_rev"),
        F.col("r.revision_seconds_to_identity_revert").alias("secs_to_revert"),
        F.col("rv.is_bot").alias("reverter_is_bot"),
        F.col("r.is_bot").alias("reverted_is_bot"),
    ]
    if has_title:
        select_cols.insert(1, F.col("r.page_title_norm").alias("page_title"))

    reverts = (
        r.join(
            rv,
            (F.col("r.page_id") == F.col("rv.page_id"))
            & (F.col("r.revision_first_identity_reverting_revision_id") == F.col("rv.revision_id")),
        )
        .where(F.col("r.ukey") != F.col("rv.ukey"))
        .select(*select_cols)
    )

    plan_str = reverts._jdf.queryExecution().executedPlan().toString()
    exchange_cnt = plan_str.count("Exchange ")
    join_type = "SortMergeJoin" if "SortMergeJoin" in plan_str else ("BroadcastHashJoin" if "BroadcastHashJoin" in plan_str else "Other")
    print(f"[plan] source={source_tag} | join={join_type} | shuffle_exchanges={exchange_cnt}")

    with C.Timer() as t:
        reverts.write.mode("overwrite").parquet(C.path("parquet", "reverts"))

    n = spark.read.parquet(C.path("parquet", "reverts")).count()
    print("revert sayısı:", n)
    mode_label = os.environ.get("MODE_LABEL", "spark-local")
    if a.bucketed:
        mode_label = f"{mode_label}-bucketed"
    C.log_bench(
        "revert_selfjoin",
        mode_label,
        os.environ.get("SIZE_LABEL", "1month"),
        t.seconds,
        f"src={source_tag},exchanges={exchange_cnt}",
    )


if __name__ == "__main__":
    main()
