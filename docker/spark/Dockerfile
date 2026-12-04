# Simüle çok düğümlü küme için tek imaj: master, worker'lar ve driver aynı imajı kullanır
# (driver ile executor'larda Python + Spark sürümü birebir aynı olsun diye).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
RUN pip install --no-cache-dir "pandas==2.2.*" "pyarrow==17.*" "numpy==1.26.*" \
 && ln -sf /usr/bin/python3 /usr/local/bin/python

# Repo WSL'den bind mount ediliyor; dosyalar WSL kullanıcısına (genelde uid 1000) ait.
# Konteynerleri aynı uid ile çalıştırıyoruz ki data/ altına yazabilsinler.
ARG UID=1000
RUN (getent passwd ${UID} >/dev/null || useradd -u ${UID} -m -s /bin/bash sparkuser) \
 && mkdir -p /tmp/spark-work && chmod 1777 /tmp/spark-work

ENV SPARK_HOME=/opt/spark \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    SPARK_WORKER_DIR=/tmp/spark-work \
    SPARK_NO_DAEMONIZE=true \
    PATH=/opt/spark/bin:$PATH

USER ${UID}
