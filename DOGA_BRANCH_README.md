# doga/duzeltmeler: Yusuf'un dalının üstüne yapılanlar

Bu dal `yusuf/ml-graphframes-bucketing` dalından açıldı. Yusuf'un kodunu değiştirmedik, üstüne 3 aylık gerçek veriyle çalıştırma, daha sağlam bir ML değerlendirmesi ve birkaç düzeltme ekledik. Tek yeni kod dosyası `src/08b_ml_eval.py`.

## Veri

Ocak, Şubat ve Mart 2026 dosyaları (`2026-10.enwiki.2026-01/02/03.tsv.bz2`, toplam yaklaşık 1,7 GB). Dosyaları indirdikten sonra `bzip2 -tv data/raw/*.bz2` ile sağlam olduklarını kontrol edin. İndirme bitmeden `01_to_parquet.py` çalıştırırsanız Spark yarım dosyayı hata vermeden okuyor ve sayılar sessizce yanlış çıkıyor. Bize de böyle oldu: ilk denemede Şubat'ın yarısı okunmuştu.

4,8 GB RAM'li WSL'de, `DRIVER_MEM=3g SHUFFLE_PARTS=32 CORES=2` ile üç ay sorunsuz çalıştı.

## 3 aylık sayılar

| | Ocak (1 ay) | Ocak-Mart (3 ay) |
|---|---|---|
| revizyon (sadece makale alanı) | 3.472.378 | 10.480.802 |
| revert | 187.529 | 555.880 |
| edit war sayfa-günü | 4.207 | 12.923 |
| farklı sayfa | 3.705 | 10.713 |
| 3RR ihlali (24 saat kayan pencere) | | 18.433 |

`01_to_parquet.py` 321 sn, revert self-join 20,3 sn (düz Parquet).

## Bucketed tablo

`python src/03_reverts.py --bucketed` ile aynı 555.880 revert çıkıyor, shuffle sayısı 2'den 0'a düşüyor, self-join 20,3 sn'den 13,4 sn'ye iniyor. Bu tek bir ölçüm, raporda kullanmadan önce birkaç tekrar lazım. Bir de bucketed tabloyu yazmak 87 sn sürüyor, yani tek seferlik iş için toplamda kazanç yok. Kazanç aynı tabloyu tekrar tekrar kullanınca ve daha büyük veride görünür.

## ML değerlendirmesi (`src/08b_ml_eval.py`)

`08_ml.py` tek bir zaman kesimiyle ve güven aralığı olmadan çalışıyordu. 08b onun `build_table` fonksiyonunu kullanıp üstüne şunları ekliyor:

- 3 kesimli rolling-origin değerlendirme (her biri 10 günlük test penceresi)
- sayfa bazlı bootstrap ile %95 güven aralığı, modeller arası fark için de
- eşit skorlarda rastgele sıralama (Spark'ın `limit(k)`'sı eşitlikte keyfi seçiyordu)
- sadece geçmişe bakan editör özniteliği: o gün düzenleme yapanların günden önceki revert sayısı

Çalıştırma:

```
export LOCAL=1 PYTHONPATH=src DRIVER_MEM=3g SHUFFLE_PARTS=32 CORES=2
python src/08b_ml_eval.py --mode all
python src/08b_ml_eval.py --mode onset
```

Her mod yaklaşık 8 dakika. Sonuç `results/ml_eval.csv` içine yazılır.

### Sonuçlar (havuzlanmış test, 3 kesim)

| mod | model | AP | %95 GA |
|---|---|---|---|
| all | random forest | 0,0381 | 0,032 – 0,045 |
| all | logreg | 0,0359 | 0,029 – 0,044 |
| all | reverts3 baseline | 0,0226 | 0,019 – 0,027 |
| all | persist baseline | 0,0202 | 0,017 – 0,025 |
| onset | random forest | 0,0154 | 0,014 – 0,019 |
| onset | reverts3 baseline | 0,0109 | 0,010 – 0,013 |

Taban oran `all`'da 0,0078, `onset`'te 0,0057.

- AP'de model baseline'ları geçiyor ve fark güvenilir. Random forest − persist farkı +0,018 (aralık +0,013 ile +0,023). Üç kesimin üçünde de aynı yön.
- Mutlak seviye düşük: `all`'da taban oranın yaklaşık 5 katı, `onset`'te yaklaşık 2,7 katı. Bu bir sıralama aracı, tek başına güvenilir bir alarm sistemi değil.
- lift@k farkları çoğunlukla belirsiz (güven aralıkları sıfırı içeriyor), lift@50 hiç kullanılmamalı.
- Kullanıcı geçmişi öznitelikleri hiçbir fark yaratmadı.
- 08b'deki AP, `08_ml.py`'deki PR-AUC ile aynı şey değil (tanım ve eşitlik çözümü farkı). İkisini yan yana karşılaştırmayın.

## Dikkat edilmesi gerekenler

- **Graf öznitelikleri sızıntı yapabilir.** `08_ml.py`, kullanıcı başına tek bir PageRank/topluluk değerini tüm dönemin grafından alıp her revizyona tarihine bakmadan bağlıyor. `n_graph_editors` ise "bu kişi ileride bir çatışmaya karışacak" bilgisini taşıyor. `--end-date` testi korur ama eğitim satırları hâlâ geleceği görüyor. Bu yüzden 08b graf özniteliklerini hiç kullanmıyor. Graf analizini betimleyici bir sonuç olarak tutmayı öneriyoruz.
- **M istatistiğinin tepesinde liste ve güncel olay sayfaları var** (`Deaths_in_2026`, turnuva ve seçim sayfaları). Bunlara "en tartışmalı sayfalar" demek doğru olmaz, "çok editörlü, karşılıklı revert yoğun sayfalar" daha dürüst.
- **List_of_controversial_issues doğrulaması düşük** (ilk 200'de 1 isabet). Başlık biçimi uyuşuyor, kod doğru. Liste kalıcı tartışmalı konuları içeriyor, bizim birkaç haftalık pencere güncel olayları yakalıyor. Mutlak precision yerine rastgele taban orana göre oran vermek daha adil olur.
- `results/benchmarks.csv` içinde `to_parquet` satırı `1month` etiketli kalmış, 3 aylık çalıştırmaya ait. `SIZE_LABEL=3month` ayarlamayı unutmayın.

## Yapılmadı / kalanlar

- 3 aylık Pandas ve Spark benchmark (1, 2, 4, tüm çekirdek)
- streaming yük testi (100 / 1.000 / 10.000 olay/sn)
- çok düğümlü çalıştırma
- GraphFrames ile networkx süre karşılaştırması
- ilerleme dokümanını bu sonuçlara göre güncellemek
