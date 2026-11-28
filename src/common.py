"""Tüm betiklerin ortak yardımcıları.

Ortam değişkenleri (hepsi opsiyonel):
  LOCAL=1         -> Spark'ı yerelde (local[*]) çalıştır. Kümede (spark-submit --master ...) BUNU KOYMAYIN.
  DATA_DIR=data   -> Verinin kök klasörü. Kümede gs://bucket/data gibi ortak bir yol verin.
  DRIVER_MEM=4g   -> Spark driver belleği (RAM'inizden en az 3-4 GB eksik yazın).
  CORES=2         -> local[2] (çekirdek ölçekleme deneyi için; LOCAL yerine geçer)
  SHUFFLE_PARTS=32 -> shuffle bölüm sayısı (büyük veride 64-200'e çıkarın).
"""
import csv
import os
import time

DATA_DIR = os.environ.get("DATA_DIR", "data")
RESULTS_DIR = os.environ.get("RESULTS_DIR", "results")


def path(*parts):
    """DATA_DIR altında yol üretir (gs:// ve hdfs:// ile de çalışır)."""
    return "/".join([DATA_DIR.rstrip("/")] + list(parts))


def get_spark(app="wiki-editwar", cores=None, extra_packages=None):
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(app)
    if cores is None and os.environ.get("CORES"):
        cores = os.environ["CORES"]
    if cores is not None:
        b = b.master(f"local[{cores}]")
    elif os.environ.get("LOCAL"):
        b = b.master("local[*]")
    b = (b.config("spark.driver.memory", os.environ.get("DRIVER_MEM", "4g"))
          .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTS", "32"))
          .config("spark.ui.showConsoleProgress", "false")
          .config("spark.sql.session.timeZone", "UTC"))
    if extra_packages:
        b = b.config("spark.jars.packages", ",".join(extra_packages))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def kafka_package():
    """Kurulu PySpark sürümüne uygun Kafka bağlayıcı paketinin adı."""
    import pyspark

    v = pyspark.__version__
    scala = "2.13" if int(v.split(".")[0]) >= 4 else "2.12"
    return f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{v}"


def graphframes_package():
    import pyspark

    v = pyspark.__version__
    if int(v.split(".")[0]) >= 4:
        return "io.graphframes:graphframes-spark4_2.13:0.9.2"
    return "io.graphframes:graphframes-spark3_2.12:0.9.2"


def log_bench(step, mode, size, seconds, note=""):
    """results/benchmarks.csv dosyasına bir satır ekler (grafikler buradan çizilir)."""
    os.makedirs(RESULTS_DIR, exist_ok=True)
    p = os.path.join(RESULTS_DIR, "benchmarks.csv")
    new = not os.path.exists(p)
    with open(p, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["step", "mode", "size", "seconds", "note"])
        w.writerow([step, mode, size, round(seconds, 2), note])
    print(f"[bench] {step} | {mode} | {size} | {seconds:.1f}s {note}")


class Timer:
    def __enter__(self):
        self.t0 = time.time()
        return self

    def __exit__(self, *a):
        self.seconds = time.time() - self.t0


def add_ukey(df, cols):
    """Kullanıcı anahtarı: kayıtlıysa user id, anonimse (IP) kullanıcı adı.

    Anonim editörleri atmamak için gerekli (event_user_id onlarda null).
    """
    from pyspark.sql import functions as F

    name_col = None
    for c in ("event_user_text_historical", "event_user_text"):
        if c in cols:
            name_col = c
            break
    if name_col is None:
        return df.withColumn("ukey", F.col("event_user_id").cast("string"))
    return df.withColumn(
        "ukey", F.coalesce(F.col("event_user_id").cast("string"), F.col(name_col)))


def is_bot_expr():
    from pyspark.sql import functions as F

    return F.coalesce(F.col("event_user_is_bot_by"), F.lit("array()")) != F.lit("array()")
