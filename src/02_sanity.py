"""Adım 4: Sanity check - Parquet makul mü?

Kullanım: LOCAL=1 python src/02_sanity.py
Bakılacaklar:
  * 'bot olmayan geri alınan' sayısı, proposal'daki API örneğiyle (aylık ~100-200 bin) aynı mertebede mi?
  * Son tabloda geri alınma oranı (frac) ~1 olan, n'si büyük sayfalar var mı?
    (Wikimedia'da silinmiş revizyon yüzünden bir sayfanın aylarca düzenlemesinin 'geri alınmış'
     görünmesi gibi bilinen veri hataları raporlanmış; bunlar sonuçları şişirir.)
"""
from pyspark.sql import functions as F

import common as C


def main():
    spark = C.get_spark("02_sanity")
    rev = spark.read.parquet(C.path("parquet", "revisions"))
    print("sütunlar:", len(rev.columns))
    print("toplam revizyon:", rev.count())
    rev.groupBy("ym").count().orderBy("ym").show()
    rv = rev.filter("revision_is_identity_reverted")
    print("geri alınan revizyon:", rv.count())
    human = rev.filter(~C.is_bot_expr(rev.columns)) if "event_user_is_bot_by" in rev.columns else rev
    print("bot olmayan geri alınan:", human.filter("revision_is_identity_reverted").count())
    print("kullanıcısı null (anonim ya da gizlenmiş):", rev.filter("event_user_id IS NULL").count())
    print("\nEn çok geri alınan sayfalar (frac ~1 ve n büyükse şüpheli):")
    (rev.groupBy("page_id")
        .agg(F.count("*").alias("n"),
             F.sum(F.col("revision_is_identity_reverted").cast("int")).alias("reverted"))
        .withColumn("frac", F.round(F.col("reverted") / F.col("n"), 3))
        .orderBy(F.desc("reverted")).show(15))
    print("Geri alma süresi dağılımı (saniye):")
    rev.filter("revision_seconds_to_identity_revert IS NOT NULL").selectExpr(
        "percentile_approx(revision_seconds_to_identity_revert, array(0.1,0.5,0.9,0.99)) as q"
    ).show(truncate=False)


if __name__ == "__main__":
    main()
