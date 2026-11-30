"""Tüm betiklerin ortak yardımcıları.

Ortam değişkenleri (hepsi opsiyonel):
  LOCAL=1         -> Spark'ı yerelde (local[*]) çalıştır. Kümede (spark-submit --master ...) BUNU KOYMAYIN.
  DATA_DIR=data   -> Verinin kök klasörü. Kümede s3a://, gs:// veya hdfs:// gibi ortak bir yol verin.
  DRIVER_MEM=4g   -> Spark driver belleği (RAM'inizden en az 3-4 GB eksik yazın).
  CORES=2         -> local[2] (çekirdek ölçekleme deneyi için; LOCAL yerine geçer)
  SHUFFLE_PARTS=32 -> shuffle bölüm sayısı (büyük veride 64-200'e çıkarın).
  SPARK_MASTER=... -> Kümeye bağlan (ör. spark://spark-master:7077). LOCAL/CORES verilmişse onlar önceliklidir.
                      Hiçbiri yoksa spark-submit'in/kümenin varsayılanı kullanılır (Dataproc'ta YARN).
  SPARK_CONF="k=v;k=v" -> Ek Spark ayarları (ör. "spark.cores.max=4;spark.executor.cores=2").
"""
import csv
import os
import time

DATA_DIR = os.environ.get("DATA_DIR", "data")
RESULTS_DIR = os.environ.get("RESULTS_DIR", "results")


def _is_uri(p):
    """gs://, s3a://, hdfs://, file:// gibi adresler yerel dosya yolu değildir."""
    return "://" in str(p)


def path(*parts):
    """DATA_DIR altında yol üretir (s3a://, gs:// ve hdfs:// ile de çalışır)."""
    return "/".join([DATA_DIR.rstrip("/")] + list(parts))


def get_spark(
    app="wiki-editwar",
    cores=None,
    extra_packages=None,
    enable_hive=False,
    disable_broadcast=False,
):
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(app)
    if cores is None and os.environ.get("CORES"):
        cores = os.environ["CORES"]
    if cores is not None:
        b = b.master(f"local[{cores}]")
    elif os.environ.get("LOCAL"):
        b = b.master("local[*]")
    elif os.environ.get("SPARK_MASTER"):
        b = b.master(os.environ["SPARK_MASTER"])

    b = (
        b.config("spark.driver.memory", os.environ.get("DRIVER_MEM", "4g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTS", "32"))
        .config("spark.sql.sources.bucketing.enabled", "true")
        .config("spark.sql.bucketing.coalesceBucketsInJoin.enabled", "true")
        .config("spark.sql.requireAllClusterKeysForCoPartition", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.ivy", os.environ.get("SPARK_IVY_DIR", "/tmp/.ivy2"))
    )

    if enable_hive:
        # Veri gs:// / hdfs:// gibi bir adresteyse warehouse da orada olmalı (bütün düğümler
        # erişebilsin). os.path.abspath("gs://...") bozuk bir yerel yol üretiyordu.
        if _is_uri(DATA_DIR):
            wh_dir = path("warehouse")
            meta_dir = os.path.abspath("metastore_db")  # metastore driver makinesinde kalır
        else:
            wh_dir = os.path.abspath(path("warehouse"))
            meta_dir = os.path.abspath(path("metastore_db"))
            os.makedirs(wh_dir, exist_ok=True)
        b = (
            b.config("spark.sql.warehouse.dir", wh_dir)
            .config(
                "javax.jdo.option.ConnectionURL",
                f"jdbc:derby:;databaseName={meta_dir};create=true",
            )
            .enableHiveSupport()
        )

    if disable_broadcast:
        b = b.config("spark.sql.autoBroadcastJoinThreshold", "-1")

    if extra_packages:
        b = b.config("spark.jars.packages", ",".join(extra_packages))

    for kv in filter(None, os.environ.get("SPARK_CONF", "").split(";")):
        k, v = kv.split("=", 1)
        b = b.config(k.strip(), v.strip())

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
    """Kurulu PySpark sürümüne uygun GraphFrames JAR koordinatı."""
    import pyspark

    v = pyspark.__version__
    major = int(v.split(".")[0])
    minor = int(v.split(".")[1])
    if major >= 4:
        return "io.graphframes:graphframes-spark4_2.13:0.9.2"
    if major == 3 and minor >= 5:
        return "graphframes:graphframes:0.8.3-spark3.5-s_2.12"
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
    """Kullanıcı anahtarı: kayıtlıysa user id, anonimse (IP / temp account) kullanıcı adı.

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
        "ukey", F.coalesce(F.col("event_user_id").cast("string"), F.col(name_col))
    )


def _is_nonempty_array_str(col_name):
    from pyspark.sql import functions as F

    c = F.trim(F.coalesce(F.col(col_name), F.lit("")))
    return (c != "") & (c != "array()")


def is_bot_expr(cols=None):
    """Hem gerçek MediaWiki TSV (NULL/'' veya 'name,group') hem sentetik ('array()') formatla uyumlu bot kontrolü."""
    from pyspark.sql import functions as F

    expr = None
    for c in ("event_user_is_bot_by", "event_user_is_bot_by_historical"):
        if cols is None or c in cols:
            cond = _is_nonempty_array_str(c)
            expr = cond if expr is None else (expr | cond)
    return expr if expr is not None else F.lit(False)


def has_prior_block_expr(cols=None):
    """Kullanıcının geçmişte engel (block) alıp almadığını kontrol eder."""
    from pyspark.sql import functions as F

    if cols is not None and "event_user_blocks_historical" not in cols:
        return F.lit(False)
    return _is_nonempty_array_str("event_user_blocks_historical")
