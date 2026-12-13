"""Adım 3b: revert'e karışan revizyonların ek bilgileri (kavga tanımı v2 için).

01_to_parquet.py'ye dokunmadan, ham TSV'den sadece revert'e karışan revizyonları
(geri alan VEYA geri alınan) tekrar okur ve şu bilgileri küçük bir tabloya yazar:
  tags         : revizyon etiketleri (mw-rollback, mw-undo, twinkle, huggle, ...)
  comment      : düzenleme özeti, ilk 200 karakter ("Reverted edits by X ... vandalism" gibi)
  user_groups  : kullanıcının o anki grupları (rollbacker, sysop, extendedconfirmed, ...)
  first_edit_ts: kullanıcının ilk düzenleme zamanı (hesap yaşı için)

Kullanım:
  LOCAL=1 DATA_DIR=runs/1y python src/01b_revert_meta.py
Girdi : DATA_DIR/raw/*.tsv.bz2 (RAW_GLOB ile değiştirilebilir)
Çıktı : DATA_DIR/parquet/revert_meta  (revision_id, page_id, tags, comment, user_groups, first_edit_ts)
"""
import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

import common as C

COLS_FILE = os.environ.get("COLS_FILE", "src/cols.txt")
RAW_GLOB = os.environ.get("RAW_GLOB", C.path("raw", "*.tsv.bz2"))
SIZE = os.environ.get("SIZE_LABEL", "1month")


def col_or_null(df, name, dtype="string"):
    return F.col(name) if name in df.columns else F.lit(None).cast(dtype)


def main():
    cols = [l.strip() for l in open(COLS_FILE) if l.strip()]
    spark = C.get_spark("01b_revert_meta")
    schema = T.StructType([T.StructField(c, T.StringType()) for c in cols])

    with C.Timer() as t:
        df = (
            spark.read.option("sep", "\t")
            .option("header", "false")
            .option("quote", "\u0000")
            .option("escape", "\u0000")
            .option("nullValue", "")
            .schema(schema)
            .csv(RAW_GLOB)
        )
        df = df.filter((F.col("event_entity") == "revision") & (F.col("event_type") == "create"))
        ns = os.environ.get("NAMESPACES", "0")
        if ns != "all" and "page_namespace" in df.columns:
            df = df.filter(F.col("page_namespace").isin(ns.split(",")))
        df = df.filter(
            (F.col("revision_is_identity_revert") == "true")
            | (F.col("revision_is_identity_reverted") == "true")
        )
        groups_col = next(
            (c for c in ("event_user_groups_historical", "event_user_groups") if c in df.columns), None
        )
        out = df.select(
            F.col("revision_id").cast("long").alias("revision_id"),
            F.col("page_id").cast("long").alias("page_id"),
            col_or_null(df, "revision_tags").alias("tags"),
            F.substring(col_or_null(df, "event_comment"), 1, 200).alias("comment"),
            (F.col(groups_col) if groups_col else F.lit(None).cast("string")).alias("user_groups"),
            F.to_timestamp(col_or_null(df, "event_user_first_edit_timestamp")).alias("first_edit_ts"),
        )
        out.write.mode("overwrite").parquet(C.path("parquet", "revert_meta"))

    n = spark.read.parquet(C.path("parquet", "revert_meta")).count()
    print("revert_meta satırı:", n)
    C.log_bench("revert_meta", os.environ.get("MODE_LABEL", "spark-local"), SIZE, t.seconds)


if __name__ == "__main__":
    main()
