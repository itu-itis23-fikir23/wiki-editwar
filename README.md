# doga/duzeltmeler: Yusuf'un dalının üstüne yapılanlar

> Projenin ilk README'si (genel kurulum ve kullanım anlatımı) için [README_ILK.md](README_ILK.md) dosyasına bakın.

Bu dal `yusuf/ml-graphframes-bucketing` dalından açıldı. Yusuf'un kodunu bozmadık, üstüne 3 aylık gerçek veriyle çalıştırma, daha sağlam bir ML değerlendirmesi, benchmark ve Kafka yük testi ekledik. Bu dosya, kaldığımız yerden devam etmek isteyen biri için yazıldı: ne yaptık, nasıl tekrar çalıştırılır, sonuçlar ne, nelere dikkat etmek lazım, sırada ne var.

Bu daldaki sonuçların hepsi `reports/3month/` klasöründe (CSV, loglar, grafikler). `results/` klasörü `.gitignore`'da, herkes kendi bilgisayarında üretiyor.

## Kısaca nerede duruyoruz

| Progress Plan maddesi | Durum |
|---|---|
| Spark + Kafka Docker'da | Kafka Docker'da, Spark Docker'da değil (venv içinde yerel) |
| Parquet + revert tablosu | Bitti, 3 ay |
| Çok düğümlü kurulum ve ilk çalıştırma | **Yapılmadı** |
| Edit war etiketleme, ilk tartışmalı sayfalar | Bitti, 3 ay |
| Kafka replay ve 3RR alarmları | Bitti, 3 aylık veriyle ve yük testiyle |
| 3 aya ölçekleme, tek düğüm / çok çekirdek karşılaştırması | Bitti. Çok düğüm yok. |
| Çatışma grafı | İlk sürüm bitti, ama merkezi düğümler büyük ihtimalle devriye hesapları (aşağıya bak) |
| Tahmin modeli ve kural baseline'ı | Bitti, güven aralıklı |

## Veri ve ortam

Ocak, Şubat, Mart 2026 dosyaları (`2026-10.enwiki.2026-01/02/03.tsv.bz2`, toplam yaklaşık 1,7 GB), `data/raw/` içinde.

**İndirme bitmeden `01_to_parquet.py` çalıştırmayın.** Spark yarım `.bz2` dosyasını hata vermeden okuyup bırakıyor ve sayılar sessizce yanlış çıkıyor. Bize de oldu: ilk denemede Şubat'ın yarısı okunmuştu (4,78 milyon satır çıktı, doğrusu 10,48 milyon). Önce kontrol edin:

```
bzip2 -tv data/raw/*.bz2
```

Üç dosya için de `ok` yazmalı.

Bizim ortam: Windows'ta WSL2 (Ubuntu), 8 çekirdek ama WSL'e verilen RAM 4,8 GB. Proje `~/wiki-editwar` içinde (Windows diskinde değil). Ayarlar:

```
export LOCAL=1 PYTHONPATH=src DRIVER_MEM=3g SHUFFLE_PARTS=32 CORES=2 SIZE_LABEL=3month
```

Kafka paketini Spark ilk seferinde Maven'den indiriyor. Bizde bir jar 12 dakika sürdü ve bu yüzden bir test bozuldu. Önbelleği kalıcı bir yere alın:

```
cp -r /tmp/.ivy2 ~/.ivy2
export SPARK_IVY_DIR=$HOME/.ivy2
```

## Baştan çalıştırma sırası

Eski çıktıları silip:

```
rm -rf data/parquet data/warehouse data/metastore_db derby.log results
python src/01_to_parquet.py
python src/03_reverts.py
python src/03_reverts.py --bucketed
python src/04_editwar.py
python src/07_graph.py --engine networkx
python src/08b_ml_eval.py --mode all
python src/08b_ml_eval.py --mode onset
python src/09_pandas_baseline.py
```

Çekirdek karşılaştırması (3 tekrar):

```
for rep in 1 2 3; do
  for c in 1 2 4 "*"; do
    CORES="$c" MODE_LABEL="spark-local[$c]" python src/03_reverts.py 2>&1 | grep "bench\|revert sayısı"
  done
done
```

Kafka yük testi (Docker Desktop açık olmalı):

```
docker compose up -d
./run_stream_loadtest.sh 2>&1 | tee run_stream.log
docker compose stop
```

Grafikler: `python src/10_plot.py` (benchmark grafikleri) ve `python src/11_plot_ml_eval.py --base-all 0.0078 --base-onset 0.0057` (ML sonuçları). `10_plot.py`'nin ürettiği `ml_all.png` ve `ml_onset.png` eski `ml_results.csv`'den çiziliyor, onları kullanmayın.

## Sonuçlar

### 3 aylık sayılar

| | Ocak (1 ay) | Ocak-Mart (3 ay) |
|---|---|---|
| revizyon (sadece makale alanı) | 3.472.378 | 10.480.802 |
| revert | 187.529 | 555.880 |
| edit war sayfa-günü | 4.207 | 12.923 |
| farklı sayfa | 3.705 | 10.713 |
| 3RR ihlali (24 saat kayan pencere) | | 18.433 |

### Süre ölçümleri (revert self-join, 3 ay, 3 tekrarın ortalaması)

| yöntem | süre |
|---|---|
| Pandas | 12,9 sn (tepe bellek 3,65 GB) |
| Spark, 1 çekirdek | 27,4 sn |
| Spark, 2 çekirdek | 17,1 sn |
| Spark, 4 çekirdek | 16,2 sn |
| Spark, 8 çekirdek | 17,4 sn |
| Spark, bucketed (tek ölçüm) | 13,4 sn |

Bunlardan çıkanlar:
- Pandas bu veri boyutunda Spark'tan hızlı ve 3 ayda bellek yetmezliği vermedi. Ama tepe belleği 3,65 GB, 4,8 GB sınırımıza yakın. Veri iki katına çıkarsa sığmayabilir. Bu bir tahmin, 6 ay denemedik.
- Spark'ta 2 çekirdekten sonra kazanç yok. Nedenini bu ölçümle ayırt edemiyoruz (iş kısa, sabit maliyetler baskın olabilir, RAM ve disk de darboğaz olabilir).
- Bucketed tabloda shuffle sayısı 2'den 0'a düşüyor ama tabloyu yazmak 87 sn sürüyor (join'de kazanılan yaklaşık 7 sn). Tek seferlik iş için toplamda kazanç yok, tekrar kullanımda ve büyük veride görünür.
- `01_to_parquet.py` 2 çekirdekle 321 sn. Onu farklı çekirdek sayılarıyla ölçmedik.

### Tahmin modeli (`src/08b_ml_eval.py`)

`08_ml.py` tek kesimle ve güven aralığı olmadan çalışıyordu. 08b onun `build_table` fonksiyonunu kullanıp 3 kesimli rolling-origin (her biri 10 günlük test), sayfa bazlı bootstrap güven aralığı ve eşit skorlarda rastgele sıralama ekliyor. Graf (PageRank) özniteliklerini kullanmıyor (nedeni aşağıda).

| mod | model | AP | %95 GA |
|---|---|---|---|
| all | random forest | 0,0381 | 0,032 – 0,045 |
| all | lojistik regresyon | 0,0359 | 0,029 – 0,044 |
| all | baseline: son 3 gün revert sayısı | 0,0226 | 0,019 – 0,027 |
| all | baseline: bugün savaş varsa yarın da | 0,0202 | 0,017 – 0,025 |
| onset | random forest | 0,0154 | 0,014 – 0,019 |
| onset | lojistik regresyon | 0,0138 | 0,012 – 0,016 |
| onset | baseline: son 3 gün revert sayısı | 0,0109 | 0,010 – 0,013 |

Taban oran `all`'da 0,0078, `onset`'te 0,0057. Test: 145 bin satır / 1.130 pozitif (`all`), 134 bin satır / 762 pozitif (`onset`).

- AP'de model baseline'ları geçiyor ve fark güvenilir (random forest − persist = +0,018, aralık +0,013 ile +0,023). Üç kesimin üçünde de aynı yön.
- Mutlak seviye mütevazı: `all`'da taban oranın yaklaşık 5 katı, `onset`'te yaklaşık 2,7 katı. Bu bir sıralama aracı, tek başına güvenilir bir alarm sistemi değil.
- lift@k farklarının çoğunda güven aralığı sıfırı içeriyor, lift@50 hiç kullanılmamalı (5-10 isabetlik gürültü).
- Sızıntısız kullanıcı geçmişi öznitelikleri (`+user`) fark yaratmadı.
- 08b'deki AP, `08_ml.py`'deki Spark PR-AUC'si ile aynı şey değil. İkisini karşılaştırmayın, raporda 08b sayılarını kullanın. (`08_ml.py`'de persist baseline 0,034 çıkmıştı, 08b'de 0,020: persist ikili skor ve çok eşitlik var, Spark'ın hesabı eşitlikte iyimser kalıyor.)

### Çatışma grafı (networkx, 3 ay)

201.518 düğüm, 278.596 çatışma kenarı, 12.577 ittifak kenarı, 1.138 karşılıklı bileşen, 1.470 ittifak topluluğu. 20 saniye.

PageRank'te en üstteki 10 kullanıcının hepsi çok yüksek out-degree'li (3 ayda yaklaşık 1.200-6.400 revert) ve nadiren geri alınıyor (in-degree 135-462). Bu profil edit war yapan kişiden çok vandalizm devriyesine ya da bot bayrağı taşımayan araçlara benziyor (kimlikler hash'li, doğrulayamıyoruz, bu bir çıkarım). En büyük ittifak topluluğu 2.131 kişi, ikincisi 33, ve ilk 10 merkezi düğümün hepsi topluluk 1'de. Yani şu anki graf "kim kiminle savaşıyor"dan çok "kim kimi geri alıyor"u gösteriyor.

### Kafka yük testi (3 aylık revert verisinin ilk N olayı, `run_stream_loadtest.sh`)

| üretim hızı | olay | ort. gecikme WAR / 3RR | en yüksek WAR / 3RR | işleme hızı WAR / 3RR (satır/sn) |
|---|---|---|---|---|
| 100/sn | 6.000 | 2,7 / 3,0 sn | 6,7 / 5,4 sn | 131 / 174 |
| 1.000/sn | 60.000 | 2,8 / 3,0 sn | 6,3 / 8,8 sn | 1.139 / 1.278 |
| 10.000/sn | 300.000 | 12,8 / 8,0 sn | 26,8 / 32,6 sn | 4.108 / 3.413 |

- 1.000 olay/sn'ye kadar gecikme 3 saniye civarında (5 saniyelik tetikleyici içinde). 10.000/sn'de Spark yetişemiyor, arkada birikme oluşuyor. Bu makinede sürdürülebilir hız kabaca 1.000 ile 3.500 olay/sn arasında, tam sınırı ara hızlarla denemedik.
- Gecikme tanımı: `alarmı yazan batch'in zamanı − alarmı oluşturan olayların en geç ingest zamanı` (`06_stream_alerts.py` satır 40). Kuyrukta bekleme dahil.
- İşleme hızı = satır sayısı ÷ batch'lerin hesaplama süresi. Düşük yükte sabit batch maliyeti baskın olduğu için 100/sn'deki 131-174 değeri kapasite değil. Kapasite tahmini sadece 10.000/sn satırı.
- Aşırı yükte gecikme çalıştırmadan çalıştırmaya çok oynuyor (aynı testte WAR ortalaması bir seferinde 8,3, bir seferinde 12,8 sn). Büyüklük mertebesi olarak okuyun.
- Ham alarm sayısı da biraz oynuyor, çünkü "update" modunda alarm batch sınırlarına göre üretiliyor. Etkilenen sayfa sayısı (133, 6.927 gibi) tutarlı. Raporda sayfa sayısını kullanın. Alarm sayıları hızlar arasında karşılaştırılamaz, çünkü her testte farklı sayıda olay oynatıldı.
- Bu bir replay, canlı veri değil. Kafka aynı bilgisayarda, tek broker.

## Dikkat edilmesi gerekenler

- **Graf özniteliklerinde sızıntı riski (`08_ml.py`).** Kullanıcı başına tek bir PageRank / topluluk değeri tüm dönemin grafından alınıp her revizyona tarihine bakmadan bağlanıyor. `n_graph_editors` ise "bu kişi ileride bir çatışmaya karışacak" bilgisini taşıyor. `--end-date` testi korur ama eğitim satırları hâlâ geleceği görüyor. Bu yüzden 08b graf özniteliklerini kullanmıyor. Önerimiz: graf analizini betimleyici bir sonuç olarak tutmak ve ML'e PageRank sokmamak. `08_ml.py` graf tablosu varsa onu otomatik kullanıyor, `--no-graph` ile kapatın.
- **M istatistiğinin tepesinde liste ve güncel olay sayfaları var** (`Deaths_in_2026`, turnuva ve seçim sayfaları). "En tartışmalı sayfalar" demek doğru olmaz, "çok editörlü, karşılıklı revert yoğun sayfalar" daha dürüst.
- **List_of_controversial_issues doğrulaması düşük** (3 ayda ilk 200'de 1 isabet). Başlık biçimi uyuşuyor, kod doğru. Liste kalıcı tartışmalı konuları içeriyor, bizim birkaç aylık pencere güncel olayları yakalıyor. Mutlak precision yerine rastgele taban orana göre oran (lift) vermek daha adil.
- **`06_stream_alerts.py` yarış durumu düzeltildi.** İki sorgu aynı `alerts` klasörüne yazıp birbirinin geçici dosyalarını siliyordu. Artık her sorgu kendi alt klasörüne yazıyor (`alerts/rr3`, `alerts/war`). Eski sürümle yapılan Kafka sonuçlarında bir sorgu sessizce kısmi veriyle çalışmış olabilir.
- `results/benchmarks.csv`'deki `conflict_graph` satırında boyut etiketi `current` yazıyor (3month değil).
- İlk `01_to_parquet` ölçümü yanlış etiketle (`1month`) kaydedilmişti, `sed` ile düzeltildi. Yeni çalıştırmalarda `SIZE_LABEL=3month` ayarlamayı unutmayın.
- Windows'tan indirilen dosyalar yanında `*:Zone.Identifier` bırakıyor, `.gitignore`'a eklendi.

## Yapılmadı / sıradaki işler

1. **Çok düğümlü ilk çalıştırma.** En büyük eksik. Önce hocaya küme verip vermeyeceğini sormak lazım. Olmazsa Dataproc ya da Yusuf'un AWS planı, ya da Docker'da simüle edilmiş Spark kümesi (raporda "tek makinede simüle edilmiş" diye açıkça belirtilmeli).
2. Grafı anlamlı hâle getirmek: kenarları sadece edit war sayfa-günleriyle sınırlamak (şu an tüm revertler var). Ardından GraphFrames ile networkx'in süre karşılaştırması.
3. Kafka yük testinde ara hızlar (2.000, 3.000 olay/sn) ve tekrar, sürdürülebilir hız sınırını daraltmak için.
4. İsteğe bağlı: `01_to_parquet.py`'yi 1/2/4/8 çekirdekle ölçmek (her seferinde Parquet'i silip yeniden yazmak gerekir, yaklaşık 25-30 dakika), bucketed ölçümünü 3 kez tekrarlamak.
5. İlerleme dokümanını bu sonuçlarla güncellemek ve progress report'u yazmak.
6. Graf sızıntısı konusunu ekiple konuşmak: ML'de PageRank kalacak mı?
7. Proposal'daki `[...]` boşluklarını doldurmak (dosya adı, boyut gibi).

## `reports/3month/` içeriği

`ml_eval.csv` (08b sonuçları), `stream_metrics.csv` ve `run_stream.log` (Kafka testi), `benchmarks.csv` ve `bench_*.png` (süre ölçümleri), `ml_eval_all.png` ve `ml_eval_onset.png` (ML grafikleri), `controversial_validation.csv`, ve ilgili `run*.log` dosyaları.
