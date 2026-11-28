from pyspark.sql import functions as F
import common as C


def main():
    spark = C.get_spark("02b_namespace")
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    rev = rev.withColumn("ns", F.col("page_namespace").cast("int"))
    print("\nİsim alanına göre revizyon ve revert sayıları:")
    (rev.groupBy("ns").agg(F.count("*").alias("revizyon"),
                           F.sum(F.col("revision_is_identity_reverted").cast("int")).alias("geri_alinan"),
                           F.countDistinct("page_id").alias("sayfa"))
        .withColumn("revert_orani", F.round(F.col("geri_alinan") / F.col("revizyon"), 3))
        .orderBy(F.desc("revizyon")).show(15, truncate=False))
    top = (rev.groupBy("page_id", "ns")
              .agg(F.count("*").alias("n"), F.sum(F.col("revision_is_identity_reverted").cast("int")).alias("reverted"))
              .orderBy(F.desc("reverted")).limit(15))
    print("En çok geri alınan 15 sayfa (sayfayı görmek için: https://en.wikipedia.org/?curid=<page_id>):")
    top.show(15, truncate=False)


if __name__ == "__main__":
    main()
