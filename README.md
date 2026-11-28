# Wikipedia Edit War Projesi — Sıfırdan Progress Report'a Kadar

Bu klasör çalışan bir iskelet. **Önce sentetik (sahte) veriyle** her şeyin çalıştığını görün, sonra gerçek veriye geçin.
Güven seviyesi: sentetik veride Spark/Parquet/revert/etiket/producer/streaming(klasör modu)/graf(networkx)/ML/grafik **test edildi**.
**Test edilmedi:** canlı Kafka, GraphFrames motoru, çok düğümlü (Dataproc) komutlar, gerçek dump sütunları.

## 0. Bilgisayarınıza kurulacaklar (bir kez)
1. Python 3.10–3.12 (3.13 de çalıştı), Java 17 (`java -version` ile bakın; Spark için şart).
2. Docker Desktop (sadece Kafka için).
3. Terminalde, bu klasörde:
   ```
   python -m venv venv
   source venv/bin/activate        # Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```
Windows'ta en kolayı WSL2 (Ubuntu) kullanmak.

## 1. Önce deneme: sentetik veri (10 dakika)
```
export LOCAL=1 PYTHONPATH=src      # Windows PowerShell: $env:LOCAL=1; $env:PYTHONPATH="src"
bash run_all_synthetic.sh
```
Hata vermeden "TAMAM" yazarsa kurulum doğru. `results/` içinde grafikler oluşur. Bu rakamlar SAHTE veridir, rapora koymayın.

## 2. Gerçek veri (Progress Plan: 1 ay)
1. https://dumps.wikimedia.org/other/mediawiki_history/ adresini açın, en yeni klasörü seçin, `enwiki` içinden **tek bir aylık** `.tsv.bz2` dosyasını indirin (örn. `2024-01`). Dosya adı ve boyutunu (GB) not edin → proposal'daki `[...]` yerlerine yazacağınız "exact size" budur.
2. Dosyayı `data/raw/` içine koyun. Açmayın (bz2 kalsın).
3. **Sütun listesi (en kritik adım):** dump'ta başlık satırı YOK. Şema: https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Edits/MediaWiki_history_dumps → "Schema" tablosundaki sütun adlarını SIRAYLA, her satıra bir ad, `src/cols.txt` dosyasına yazın (78 civarı satır). Sonra doğrulayın:
   ```
   python src/00_check_columns.py
   ```
   Çıktıda her sütun numarasının yanında örnek değer görürsünüz. `event_entity` sütununda `revision`, `event_type`'ta `create` görmüyorsanız sıra kaymıştır; cols.txt'yi düzeltin. Eksik gerekli sütun uyarısı çıkarsa onu da düzeltin.
4. Çalıştırın (sırayla):
   ```
   export LOCAL=1 PYTHONPATH=src DRIVER_MEM=6g     # RAM'inizden 3-4 GB düşük yazın
   python src/01_to_parquet.py     # TSV -> Parquet (süre kaydedilir)
   python src/02_sanity.py         # sayılar mantıklı mı? (revert oranı, bot oranı, top sayfalar)
   python src/03_reverts.py        # revert tablosu
   python src/04_editwar.py        # edit war etiketleri, 3RR, M-statistic
   ```
   `02_sanity` çıktısında en çok revert edilen sayfalara bakın: tanıdık tartışmalı sayfalar (siyaset, savaşlar) görmelisiniz. Hepsi "kalıp çöp" sayfaysa 03'ün filtrelerini gözden geçirin. Bilinen sorun: silinmiş/null-sha1 revizyonlar aylarca düzenlemeyi "reverted" gösterebilir → `secs_to_revert` yüzdelik dilimlerine bakın, çok uzun olanları (örn. >30 gün) elemeyi düşünün.

## 3. Kafka + stream replay + 3RR alarmları
```
docker compose up -d
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic reverts --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
python src/05_producer.py --rate 1000 --limit 100000      # bir terminalde
python src/06_stream_alerts.py --source kafka --duration 120   # diğer terminalde
```
İlk çalıştırmada Spark Kafka paketini internetten indirir (1-2 dk). Çıktı: alarm sayıları, throughput, gecikme (`results/stream_metrics.csv`, `data/stream_out/alerts`). Bu bölüm sandbox'ta CANLI test edilemedi; hata alırsanız önce `docker ps` ile Kafka'nın çalıştığına, sonra `localhost:9092`'ye bakın. Kafka'sız deneme: `--to-dir` / `--source dir`.
**Dürüst not:** bu "canlı akış" değil, tarihsel verinin yeniden akıtılmasıdır (raporda böyle yazın).

## 4. Graf
```
python src/07_graph.py --engine networkx        # önce bunu
python src/07_graph.py --engine graphframes     # proposal'daki araç (test edilmedi; olmazsa networkx'le devam, raporda belirtin)
```
Kullanıcı adları hash'lenerek yazılır.

## 5. Tahmin modeli (ML) — ana soru: "yarın bu sayfada edit war olur mu?"
```
python src/08_ml.py --mode all      # tüm aday sayfalar
python src/08_ml.py --mode onset    # sadece 14 gündür sakin sayfalar: yeni savaş başlangıcı (asıl özgün kısım)
```
Zamana göre train/test ayrımı, sınıf ağırlığı, baseline'lar (kural, persist) ve PR-AUC / precision@k / lift var. Accuracy kullanmayın (sınıflar çok dengesiz). Pozitif sayısı azsa uyarı verir → 3–6 ay veriye çıkın. Modelin baseline'ı geçmemesi de dürüstçe raporlanacak geçerli bir sonuçtur.

## 6. Ölçekleme karşılaştırması (Progress Plan: tek düğüm vs çok çekirdek vs çok düğüm)
Tek makine:
```
SIZE_LABEL=1month ./run_benchmarks.sh      # Pandas, Spark 1/2/4/tüm çekirdek -> results/benchmarks.csv + grafik
```
3 ve 6 ay için aynı adımları (01, 03) yeni veriyle çalıştırıp `SIZE_LABEL=3month` verin. Pandas'ın RAM'e sığmaması (MemoryError) da bir bulgudur.

### Çok düğümlü (multi-node) — hocanın istediği kısım
Seçenek A (önerilen, ~30–60 dk): **Google Cloud Dataproc** (yeni hesapta ücretsiz kredi var; ITU'nun sunduğu bir küme varsa hocaya/bölüme sorun, ücretsiz olabilir).
Aşağıdaki komutlar TEST EDİLMEDİ; Google'ın güncel dokümanına göre kontrol edin (gcloud kurulu ve `gcloud auth login` yapılmış olmalı):
```
gsutil mb gs://BUCKET_ADI
gsutil -m cp -r data/parquet/revisions gs://BUCKET_ADI/data/parquet/revisions
gcloud dataproc clusters create wiki --region=europe-west1 --num-workers=2 \
  --master-machine-type=n2-standard-4 --worker-machine-type=n2-standard-4 --image-version=2.2-debian12
gcloud dataproc jobs submit pyspark src/03_reverts.py --cluster=wiki --region=europe-west1 \
  --py-files=src/common.py --properties=spark.executorEnv.DATA_DIR=gs://BUCKET_ADI/data \
  -- 
# (DATA_DIR ve MODE_LABEL ortam değişkenlerini job'a geçirmek için dokümandaki 'properties' yöntemine bakın;
#  MODE_LABEL="spark-3node" SIZE_LABEL="3month" olmalı ki grafikte ayrı çıksın)
gcloud dataproc clusters delete wiki --region=europe-west1   # BİTİNCE MUTLAKA SİL (para yazar)
```
Not: kümede `LOCAL=1` KULLANMAYIN. Dataproc'un Spark sürümü (3.5 ya da 4) pyspark kurulumunuzdan farklıysa kodda paket seçimi (`common.py`) kümenin sürümüne göre davranır; sorun olursa bana hata mesajını gönderin.
Seçenek B: İki bilgisayar/VM'de Spark standalone (master + worker). Daha çok uğraştırır; A yoksa.
Raporda şunları yazın: makine tipleri, düğüm sayısı, süreler, ve (varsa) neden hızlanma doğrusal olmadığı (shuffle, ağ).

## 7. Progress report'a koyacaklarınız
- Kurulum + pipeline şeması, gerçek veri boyutu (dosya adı, GB, satır sayısı, Parquet boyutu)
- 02_sanity özeti, edit war tanımı (3 kişi oturup DONDURUN) ve ilk tartışmalı sayfalar
- Kafka replay: throughput + gecikme + örnek alarmlar
- Ölçekleme tablosu/grafiği (`results/*.png`)
- Graf: topluluk sayısı, en merkezi (hash'li) düğümler
- ML: baseline ile karşılaştırma tablosu (`results/ml_results.csv`)
- Sınırlılıklar: yeniden akıtma ≠ canlı, 3RR günlük yaklaşım, bot tanımı, silinmiş revizyon hatası

## Ortam değişkenleri
`LOCAL=1` (yerel Spark), `DATA_DIR` (veri kökü, gs:// olabilir), `DRIVER_MEM`, `SHUFFLE_PARTS`, `CORES`, `COLS_FILE`, `MODE_LABEL`, `SIZE_LABEL`.
