# Wikipedia'da Edit War Tespiti ve Tahmini 

Wikipedia makalelerinde editörlerin birbirinin düzenlemesini geri aldığı "edit war" durumlarını Wikimedia'nın açık MediaWiki History verisinden buluyoruz, canlı akış gibi Kafka üzerinden yeniden oynatıp 3RR alarmları üretiyoruz ve bir sayfada ertesi gün edit war çıkıp çıkmayacağını tahmin etmeye çalışıyoruz. İşlerin büyük kısmı Spark ile yapılıyor. Pandas ile ve farklı çekirdek sayılarıyla süre karşılaştırması da projenin bir parçası.


## Klasör yapısı

```
src/
  common.py             ortak yardımcılar (Spark oturumu, süre kaydı)
  make_synthetic.py     test için sahte veri üretir
  00_check_columns.py   sütun listesini dosyayla karşılaştırır
  01_to_parquet.py      TSV'yi Parquet'e çevirir
  02_sanity.py          sayıları kontrol eder
  02b_namespace.py      isim alanlarına göre dağılım
  03_reverts.py         revert tablosunu çıkarır
  04_editwar.py         edit war etiketi, 3RR, M istatistiği
  05_producer.py        revert olaylarını Kafka'ya basar
  06_stream_alerts.py   Spark Streaming ile 3RR/WAR alarmları
  07_graph.py           çatışma ve ittifak grafı
  08_ml.py              tahmin modeli ve baseline karşılaştırması
  09_pandas_baseline.py aynı işin Pandas ile yapılmış hali
  10_plot.py            sonuç grafikleri
  cols.txt              dump dosyasının sütun adları (78 tane)
run_all_synthetic.sh    sahte veriyle hepsini deneyen betik
run_benchmarks.sh       Pandas ve Spark süre karşılaştırması
docker-compose.yml      tek düğümlü Kafka
```

## Gerekenler

- Python 3.10 veya üstü, Java 17 (Spark için şart)
- Docker (sadece Kafka kısmı için)
- En az 8 GB RAM'li bir bilgisayar. Biz Windows'ta WSL2 (Ubuntu 24.04) kullandık.

Windows'ta WSL'e varsayılan olarak RAM'in yarısı veriliyor, bu da gerçek veri için dar kalıyor. `C:\Users\KULLANICI\.wslconfig` dosyasına şunu yazıp PowerShell'de `wsl --shutdown` çalıştırdıktan sonra Ubuntu'yu yeniden açın:

```
[wsl2]
memory=5GB
swap=8GB
```

Bilgisayarınızda 16 GB varsa `memory=10GB` yapabilirsiniz.

Kurulum:

```
sudo apt update && sudo apt install -y openjdk-17-jre-headless python3-venv python3-pip git
git clone https://github.com/itu-itis23-fikir23/wiki-editwar.git
cd wiki-editwar
python3 -m venv ~/venv
source ~/venv/bin/activate
pip install -r requirements.txt
```

Projeyi Windows diskinde (`/mnt/c/...`) değil, Ubuntu'nun kendi ev klasöründe tutun. Spark orada yazarken hata veriyor.

## Önce sahte veriyle deneyin

Gerçek veriye geçmeden önce kurulumunuzun çalıştığını görmek için:

```
bash run_all_synthetic.sh
```

Sonunda `TAMAM` yazarsa Spark, Parquet, etiketleme, streaming (Kafka'sız), graf ve ML çalışıyor demektir. Buradaki sayılar sahte, rapora girmez. Gerçek veriye geçerken `rm -rf data/parquet data/stream_in data/stream_out results` ile eski çıktıları silin.

## Gerçek veri

Veri: https://dumps.wikimedia.org/other/mediawiki_history/ (CC0). İlk ay için kullandığımız dosya:

```
mkdir -p data/raw && cd data/raw
wget -c https://dumps.wikimedia.org/other/mediawiki_history/2026-10/enwiki/2026-10.enwiki.2026-01.tsv.bz2
cd ../..
```

Dosya yaklaşık 555 MB (sıkıştırılmış). Dosyada başlık satırı yok, sütun adları `src/cols.txt` içinde. Başka bir snapshot kullanırsanız sütun sayısı değişmiş olabilir, `python src/00_check_columns.py data/raw/DOSYA.tsv.bz2` ile kontrol edin.

Çalıştırma sırası:

```
export LOCAL=1 PYTHONPATH=src DRIVER_MEM=3g SHUFFLE_PARTS=32 CORES=2
python src/01_to_parquet.py
python src/02_sanity.py
python src/03_reverts.py
python src/04_editwar.py
```

`DRIVER_MEM` bilgisayarınızın RAM'inden en az 1-2 GB düşük olmalı, aksi halde Spark `OutOfMemoryError` verir. İlk dönüşüm bizde 2 çekirdekle yaklaşık 2 dakika sürdü.

İki tanım var ve bunlar sonuçları doğrudan etkiliyor:

- Sadece makaleler alınıyor (`page_namespace = 0`). Başka isim alanlarını da istiyorsanız `NAMESPACES=all` yazın. Almayınca WP:AIV, WP:ANI gibi duyuru panoları, botların temizliği yüzünden "tamamı geri alınmış" görünüp sonuçları bozuyordu.
- Sadece taze geri almalar sayılıyor: geri alınan düzenleme en geç 7 gün içinde geri alınmış olmalı. Değiştirmek için `MAX_REVERT_SECS` (saniye cinsinden, 0 yazarsanız filtre kalkar).

Edit war tanımımız: aynı sayfada, aynı gün, iki kullanıcının birbirini iki yönde de geri alması. Botlar hariç. 3RR toplu işte takvim günü bazında, streaming'de 24 saatlik kayan pencereyle hesaplanıyor. Bu yaklaşık bir hesap, gerçek kural aynı içeriğin tekrar geri alınmasına bakıyor.

## Kafka ve streaming

```
docker compose up -d
sleep 20
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic reverts --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
```

İki terminal açın. Birincide dinleyiciyi başlatın:

```
python src/06_stream_alerts.py --source kafka --duration 200
```

İlk çalıştırmada Kafka paketini indirir. Yaklaşık 60 saniye sonra ikinci terminalde olayları basın:

```
python src/05_producer.py --rate 1000 --limit 100000
```

Dinleyici bitince alarm sayılarını, işleme hızını ve gecikmeyi yazar. Ham alarm sayısı kayan pencere yüzünden şişiyor, raporda (sayfa, kullanıcı) bazında tekilleştirilmiş sayıyı kullanın. Bu bir yeniden oynatma (replay), canlı veri değil. İşi bitince `docker compose stop` ile Kafka'yı durdurup RAM'i geri alın.

## Graf ve ML

```
python src/07_graph.py --engine networkx
python src/08_ml.py --mode all
python src/08_ml.py --mode onset
```

`08_ml.py` bir sayfada ertesi gün edit war olup olmayacağını tahmin ediyor. Eğitim ve test zamana göre ayrılıyor, verinin ilk 14 günü atılıyor. `onset` modu sadece son 14 gündür sakin olan sayfalara bakıyor, yani "yeni bir savaş başlayacak mı" sorusu. Sonuçlar `results/ml_results.csv` içine yazılır. Kullandığımız ölçüler PR-AUC ve lift@k; accuracy bilerek yok, çünkü pozitif sınıf çok az.

İlk ayın sonuçlarında modeller rastgeleden çok iyi ama basit baseline'ları (örneğin "bugün savaş varsa yarın da var") PR-AUC'de geçemiyor. Eğitim penceresi çok kısa olduğu için bu şaşırtıcı değil, 3 aylık veriyle tekrar bakacağız.

`--engine graphframes` seçeneği de var ama denemedik.

## Süre karşılaştırması

```
SIZE_LABEL=1month ./run_benchmarks.sh
```

Pandas ile Spark'ı 1, 2, 4 ve tüm çekirdekle çalıştırıp `results/benchmarks.csv` ve grafiklere yazar. Çok düğümlü çalıştırma (Dataproc) için henüz bir şey denemedik.

## Bilinen sorunlar

- 4,8 GB RAM'de 3 aylık verinin revert adımı zorlanabilir. Zorlanırsa bu zaten çok düğümlü çalıştırmanın gerekçesi.
- `Deaths in 2026` gibi liste sayfaları çok editörün aynı anda düzenlediği yerler, yüksek M değeri her zaman gerçek bir savaş demek değil.
- "İttifak" grafı sadece aynı sayfada aynı kişiyi geri alanları bağlıyor, koordinasyon iddiası değil. Kullanıcı kimlikleri çıktılarda hash'li.
- Veri (`data/`) ve sonuçlar (`results/`) repoda yok, herkes kendi bilgisayarında üretiyor.

## `yusuf/ml-graphframes-bucketing` Branch Notları

Bu branch'te yapılan tüm geliştirmeler (`page_id` bucketing / 0-shuffle self-join, 24s kayan pencere 3RR, `List_of_controversial_issues` doğrulaması, gerçek `GraphFrames`, DePP+Graph ML özellikleri, adil Pandas baseline) ve **1 aylık gerçek `enwiki 2026-01` deney sonuçları** için [BRANCH_README.md](BRANCH_README.md) dosyasına bakın.
