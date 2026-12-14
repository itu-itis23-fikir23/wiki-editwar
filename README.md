# defne/cluster: 3RR düzeltmesi, simüle küme ve GCP Dataproc'ta ilk çok düğümlü çalıştırma (Defne)

Bu dal `doga/duzeltmeler`'den açıldı. Doğa'nın aşağıdaki README'si olduğu gibi duruyor; bu bölüm sadece bu dalda eklenenleri anlatıyor.

## Kavga (edit war) tanımı v2 ve 1 yıllık veri

Bu bölümdeki her şey yeni dosyalarla yapıldı. Doğa'nın ve Yusuf'un betiklerinin hiçbiri değişmedi. Eski tanım (`04_editwar.py`, aşağıda **D0**) olduğu gibi çalışmaya devam ediyor, karşılaştırmalar ona göre.

### Veri: 2026-11 snapshot'ı, 3 ay ve 1 yıl

Dosyalar `https://dumps.wikimedia.org/other/mediawiki_history/2026-11/enwiki/` altından indirildi. Ana sunucu Google Cloud'dan çok yavaş (0,2 MB/s), bu yüzden bucket'a İsveç aynasından alındı (`https://ftp.acc.umu.se/mirror/wikimedia.org/other/mediawiki_history/`, ~22 MB/s). Her seviye `scripts/run_level.sh` ile kendi klasöründe (`runs/<seviye>/`) çalışıyor, veri kopyalanmıyor, sadece symlink kullanılıyor.

| Seviye | Aylar | bz2 | Açılmış TSV | Satır (olay) | Makale revizyonu | Parquet |
|---|---|---|---|---|---|---|
| 3 ay | 2026-01..03 | 1,71 GB | 10,8 GB | 19,2 M | 10.482.222 | 0,8 GB |
| 1 yıl | 2025-12..2026-11 | 6,82 GB | 43,5 GB | 76,9 M | 42.741.130 | 3,3 GB |

3 aylık sonuçlar eski 2026-10 snapshot'ıyla tutuyor. Revert sayısı 555.880 iken 555.911 oldu. Conflict page-day (12.923), sayfa (10.713) ve 3RR (1.772) birebir aynı. Küçük farklar Wikimedia'nın geçmiş kayıtları düzeltmesinden geliyor.

Tek makine (WSL, 16 çekirdek, 48 GB) ölçümleri:

| | 3 ay | 1 yıl |
|---|---|---|
| Ham → Parquet (Spark) | 55,8 s | 217,1 s |
| Revert self-join, Spark | 5,7 s | 13,2 s |
| Revert self-join, Pandas | 4,6 s | 23,3 s |
| Pandas tepe bellek | 3,8 GB | 13,7 GB |

3 ayda Pandas daha hızlı, 1 yılda Spark öne geçiyor. Pandas'ın belleği veriyle neredeyse doğrusal artıyor; aynı eğilimle 5 yıl (~33 GB bz2) 48 GB'a sığmaz.

### D0'ın sorunları (1 yıllık veride görülenler)

1. **Vandalizm temizliği de "kavga" sayılıyor.** Vandal bir şey ekliyor, devriye geri alıyor, vandal tekrar ekliyor; bu "karşılıklı revert" oluyor. Bot dışı geri alma işlemlerinin %20,8'i özetinde ya da kullandığı araçta açıkça vandalizm/spam/sock temizliği olduğunu söylüyor.
2. **Tek bir karşılıklı revert yetiyor.** Karşılıklı revert epizotlarının (aynı iki kişi, 24 saatlik zincir) %89'unda iki taraf da sadece birer kez geri almış: A, B'yi geri alıyor, B bir kez geri koyuyor ve iş bitiyor. Wikipedia'nın tanımı ise "editörlerin birbirinin katkısını *tekrar tekrar* üstüne yazması" (WP:EW).
3. **Takvim günü sınırı keyfi.** 23:50–00:10 arasındaki bir kavga iki güne bölünüyor.
4. **Sadece iki kişilik kavgalar görülüyor.** Bir kişinin birden çok editöre karşı geri alıp durduğu durumlar (WP:AN3'teki şikâyetlerin çoğu böyle) çift bazında zayıf görünüyor.

### Doğrulama verisi: WP:AN3 (`src/12_an3_groundtruth.py`)

Wikipedia'da edit war yapan biri "Administrators' noticeboard/Edit warring" panosuna şikâyet ediliyor ve yöneticiler karar veriyor (Blocked, Page protected, No violation …). Betik bu panonun arşivlerini (`3RRArchive501`–`514` ve canlı sayfa) Wikipedia API'sinden indiriyor. Her şikâyetten sayfa adını, şikâyet edilen kullanıcıyı, sonucu, zamanları ve **şikâyette listelenen revert'lerin revizyon numaralarını** çıkarıyor.

1 yıllık pencerede 845 şikâyet var. 826'sı makale, 814'ü bizim veride bir sayfayla eşleşiyor (770 farklı sayfa). Sonuçların dağılımı: 562 blocked, 141 protected, 39 no violation, diğerleri warned/stale/…

**Ölçümün tavanı:** Şikâyetlerde listelenen revert'lerin sadece %55'i veride "identity revert" (sayfayı birebir eski haline döndüren düzenleme) olarak görünüyor; gerisi kısmi geri almalar. En az bir revert'i görünen şikâyetlerin oranı %82,2. Yani revert'leri identity revert'ten çıkaran hiçbir tanım AN3'ün %82'sinden fazlasını yakalayamaz.

Ölçülen üç şey:
- **AN3 recall:** şikâyet edilen sayfada, listelenen revert'lerin zamanı ±1 gün içinde (revert bulunamazsa şikâyet zamanı −3/+1 gün) bir kavga bulunuyor mu?
- **AN3 ile örtüşme (%):** bulunan kavgaların ne kadarı bir AN3 şikâyetine denk geliyor? Kavgaların çoğu hiç şikâyet edilmediği için bu kesinliğin (precision) **alt sınırı**. Mutlak değeri değil, tanımlar arasındaki farkı anlamlı.
- **Elle kontrol:** rastgele örneklerde iki tarafın düzenleme özetleri tek tek okundu.

### Denenen tanımlar (1 yıl, `src/04a_enrich_reverts.py` çıktısı üzerinde)

"Vandalizm hariç" sütunu, açıkça vandalizm temizliği olan revert'lerin önceden atılıp atılmadığını gösteriyor (tanım aşağıda). "Zincir": bir sayfada aralarında X saatten uzun boşluk olmayan revert'ler tek epizot. "k": epizotta en az bir kullanıcının **hem en az k kez geri alması hem en az k kez geri alınması**.

| Tanım | Vandalizm hariç | Kavgalı sayfa-gün | AN3 recall | AN3 ile örtüşme |
|---|---|---|---|---|
| **D0** (aynı gün, iki kişi karşılıklı ≥1) | hayır | 48.974 | 0,768 | %1,66 |
| Çift bazında, 24 sa zincir, karşılıklı ≥1 | hayır | 64.540 | 0,778 | %2,05 |
| Sayfa bazında, karşılıklı ≥1 | evet | 61.945 | 0,759 | %1,50 |
| Sayfa bazında, k≥1 ve ≥3 revert | evet | 53.435 | 0,751 | %1,86 |
| Çift bazında, her yönde ≥2 | evet | 5.870 | 0,391 | %8,06 |
| Sayfa bazında, k≥2 | hayır | 19.846 | 0,636 | %4,39 |
| **v2: sayfa bazında, k≥2, 24 sa zincir** | **evet** | **16.280** | **0,606** | **%5,15** |
| v2 + 3RR (bir kişi ≥4 revert ve en az 1 kez geri alınmış) | evet | 18.288 | 0,625 | %4,85 |
| Sayfa bazında, k≥3 | evet | 5.561 | 0,405 | %10,69 |
| v2, 12 sa zincir | evet | 10.126 | 0,555 | %5,78 |
| v2, 48 sa zincir | evet | 25.811 | 0,633 | %4,80 |

Okuma:
- Kavganın **yoğunluğu** en güçlü ayırt edici özellik. Toplam 2 revert'lik epizotların %1,3'ü bir AN3 şikâyetine denk geliyor, 4 revert'liklerin %4,7'si, 10+ revert'liklerin %11'i.
- Çift bazında "her yönde ≥2" şartı recall'u yarıya düşürüyor (0,39). Aynı yoğunluğu **sayfa bazında** aramak (bir kişi kime karşı olursa olsun ≥2 tur) çok daha az kavga kaçırıyor (0,61).
- Vandalizm filtresi recall'dan 3 puan götürüyor, epizotların %19'unu atıyor ve örtüşmeyi %4,39'dan %5,15'e çıkarıyor.
- k≥3 çok sıkı (recall 0,41). Karşılıklı 1-1 kabul etmek ise çok gevşek (örtüşme %1,5–2).
- 24 saatlik zincir iki komşusunun arasında kalıyor ve 3RR'ın 24 saatiyle tutarlı.

**Elle kontrol:**
- **v2:** 12 rastgele epizotun 8'i açık içerik kavgası. Bazı özetler bunu kendisi söylüyor ("Please stop the war", "can u stop editing it back to ur own liking", kaynak/kaynaksız tartışmaları). 2'si troll adlı hesapların yaptığı vandalizm (özetlerde vandalizm kelimesi geçmediği için filtreye takılmamış), 2'si belirsiz (özetler gizlenmiş ya da boş).
- **D0:** 15 rastgele 1-1 örneğin çoğu tek seferlik bir anlaşmazlık (biri geri alıyor, öteki bir kez geri koyuyor, bitiyor). Birkaçı yeni hesapların vandalizmini geri koyması.
- **3 revert'li epizotlar:** aynı YouTube linkini onlarca sayfaya ekleyen spam hesapları gibi devriye örnekleri sık görüldü. Bunlar vandalizm filtresine özet sayesinde takılıyor.

### Tanım v2 (`src/04b_editwar_v2.py`)

1. Botların yaptığı ya da maruz kaldığı revert'ler atılır (D0 ile aynı).
2. **Açıkça vandalizm/spam/sock temizliği olan revert'ler atılır.** Geri alan düzenlemenin özetinde `vandal`, `rvv`, `spam`, `test edit`, `nonsense`, `non-constructive`, `sock`, `block evasion`, `LTA`, `WP:BMB`, `WP:DENY` ya da `gibberish` geçiyorsa, veya düzenleme Huggle / AntiVandal / WikiShield / CVPI (Interceptor) gibi vandalizm devriyesi araçlarıyla yapıldıysa. Özette "good faith" / "AGF" geçiyorsa vandalizm sayılmaz.
   - Rollback, Twinkle, RedWarn ve Ultraviolet tek başına vandalizm sayılmaz, çünkü içerik kavgalarında da kullanılıyorlar. Örneğin AN3'te rollback ile kavga eden ve bu yüzden rollback yetkisi alınan bir kullanıcı var.
3. Bir sayfanın kalan revert'leri zamana göre sıralanır. Aralarında **24 saatten uzun boşluk** olmayanlar tek bir epizottur. Takvim günü sınırı yoktur.
4. Epizotta **en az bir kullanıcı hem en az 2 kez geri aldıysa hem de en az 2 kez geri alındıysa** epizot bir edit war'dır. Yani en az iki tur karşılıklı üstüne yazma var. Karşı tarafın tek kişi olması gerekmez.
5. Kavgalı sayfa-günler: epizotun başladığı günden bittiği güne kadar her gün.

**1 yıllık sonuç:** 9.607 edit war epizotu, 16.280 kavgalı sayfa-gün, 8.310 sayfa. D0'da bu sayılar 48.974 sayfa-gün ve 37.513 sayfaydı. Epizotların medyan süresi 12 saat, %90'ı 1,7 günden kısa. Spark sürümü pandas'taki deneme tezgâhıyla birebir aynı sayıları veriyor.

**Bedeli:** AN3 recall 0,77'den 0,61'e düştü. Ulaşılabilir tavan 0,82 olduğu için bu, tavanın %74'ü. Karşılığında bulunan kavgaların AN3'e denk gelme oranı 3,1 kat arttı. Şikâyette listelenen ve veride identity revert olarak görünen revert'lerin %80'i bir v2 epizotunun içinde kalıyor.

`04b` kendi AN3 değerlendirmesini de yazıyor (`results/editwar_v2_eval.csv`). Paydası sadece en az bir revert'i olan sayfalara ait şikâyetler olduğu için (793 şikâyet) recall orada biraz daha yüksek çıkıyor: D0 0,801, v2 0,631. Örtüşme D0'da %1,68, v2'de %5,23.

### Bilinen sınırlar

- Kısmi geri almalar (identity olmayan revert'ler) hiç görünmüyor. Bu D0 için de geçerli ve AN3'ün %18'ini baştan kaçırmamıza neden oluyor.
- Vandalizm filtresi özete ve araca bakıyor. Özet yazmadan vandalizm yapan hesaplar (troll kullanıcı adları gibi) kalabiliyor.
- Sayfa sıralaması (kavga günü sayısı) hâlâ çok düzenlenen sayfaları öne çıkarıyor (*Deaths in 2026*, *2026*, *WrestleMania 42* …). List_of_controversial_issues ile eşleşme her tanımda ~%0–6. Bu liste uzun vadeli konulardan oluşuyor ve bu sayfaların çoğu koruma altında, 1 yıllık pencerede kavga az oluyor. AN3 sayfalarıyla eşleşme ilk 100'de %13–22.
- AN3 sadece şikâyet edilen kavgaları kapsıyor. Örtüşme oranı kesinliğin alt sınırı.

### Çalıştırma (her seviye için, `run_level.sh`'tan sonra)

```bash
export PYTHONPATH=src DATA_DIR=runs/1y RESULTS_DIR=runs/1y/results SIZE_LABEL=1y LOCAL=1 DRIVER_MEM=24g
python src/01b_revert_meta.py            # revert'e karışan revizyonların etiket/özet/grup bilgisi (~3 dk, 1 yıl)
python src/04a_enrich_reverts.py         # zenginleştirilmiş revert tablosu + page_stats (~1 dk)
python src/12_an3_groundtruth.py --from 2025-11-25 --to 2026-12-05 --out reference/an3_reports.csv   # bir kez
python src/04b_editwar_v2.py --an3 reference/an3_reports.csv [--as-default]
```

`--as-default`, 07_graph.py ve 08_ml.py'nin okuduğu `parquet/conflict_page_days`'i v2 ile değiştirir (eskisi `conflict_page_days_d0` olarak kalır). O iki betikte hiçbir değişiklik gerekmiyor. `04_editwar.py` tekrar çalıştırılırsa D0'ı geri yazar.

---

### Önce: `doga/duzeltmeler` sonuçları başka bir makinede birebir tekrar üretildi

Aynı 3 aylık dosyalar (2026-01/02/03), Windows WSL2 Ubuntu 24.04, WSL'e 48 GB RAM / 16 çekirdek. Sayıların hepsi aynı çıktı: 10.480.802 revizyon, 555.880 revert, 12.923 conflict page-day (10.713 sayfa), graf 201.518 düğüm / 278.596 kenar. ML (08b): lojistik regresyon AP `all` 0,0359 / `onset` 0,0138 (aynı), random forest `all` 0,0364 (Doğa'da 0,0381, güven aralığı içinde; RF rastgeleliği ve çekirdek sayısı farkı).

### 1. 3RR düzeltmesi (`04_editwar.py`, `05_producer.py`, `06_stream_alerts.py`)

`reverts` tablosunda her satır bir **geri alınan** revizyon. 3RR penceresi bu satırları saydığı için, tek tıkla 4 revizyonu birden geri alan biri (tipik vandalizm temizliği) "24 saatte 4 revert" sayılıyordu. Artık sayılan şey geri alma **işlemi** (`reverting_rev` başına tek):

| | eski (satır) | düzeltilmiş (işlem) |
|---|---|---|
| 3RR ihlali, 3 ay (sayfa-gün-kullanıcı) | 18.433 | **1.772** |
| conflict page-day | 12.923 | 12.923 (değişmedi) |

`04_editwar.py` karşılaştırma için eski sayıyı da yazdırıyor. Streaming tarafında producer mesaja `reverting_rev` ekliyor, `06` pencerede `size(collect_set(reverting_rev))` sayıyor (streaming'de `countDistinct` yok). Küçük bir senaryoyla test edildi: tek işlemle 4 revizyon geri alan → ihlal yok; 4 ayrı işlem → 1 ihlal. **Kafka yük testi bu düzeltmeyle henüz tekrar koşulmadı.**

### 2. Küçük düzeltme ve bir uyarı

- `02_sanity.py`: `is_bot_expr()` kolon listesi olmadan çağrılıyordu; sentetik veride `event_user_is_bot_by_historical` olmadığı için `run_all_synthetic.sh` bu dalda bozuktu. Düzeltildi.
- **Uyarı:** `run_all_synthetic.sh` sahte veriyi `data/raw/synthetic.tsv.bz2` olarak bırakıyor. `01_to_parquet.py` `data/raw/*.tsv.bz2`'nin hepsini okuduğu için, gerçek veriye geçmeden önce bu dosyayı da silin, yoksa sahte satırlar sessizce gerçek veriye karışır.

### 3. Çok düğüm: `common.py` + Docker ile simüle küme

`common.py`'ye `SPARK_MASTER`, `SPARK_CONF` ve `gs://`/`hdfs://` warehouse desteği eklendi (yerel kullanım değişmedi; ayrıntı en alttaki "Çok düğümlü çalıştırma" bölümünde). `docker-compose.cluster.yml` tek makinede 1 master + 3 worker (2'şer çekirdek) + driver kuruyor; `scripts/cluster_bench.sh` 1/2/3 executor ile ölçüyor.

**İlk ölçüm (3 ay, tek tekrar, tek makinede simüle — düğümler aynı CPU/diski paylaşıyor, gerçek ağ yok):**

| adım | 1 exec (2 çekirdek) | 2 exec (4) | 3 exec (6) | T1/T3 |
|---|---|---|---|---|
| TSV → Parquet | 178,8 sn | 105,9 sn | 84,2 sn | 2,12x |
| bucketed tablo yazma | 34,0 sn | 21,5 sn | 18,6 sn | 1,83x |
| revert self-join | 10,9 sn | 8,8 sn | 8,2 sn | 1,33x |
| revert self-join (bucketed, 0 shuffle) | 7,1 sn | 6,4 sn | 6,9 sn | ~1,0x |

- Ağır, CPU'ya dayalı iş (bz2 açma + ayrıştırma) iyi ölçekleniyor (3 kat kaynakla 2,1 kat).
- Self-join 3 ayda çok kısa; sabit maliyetler (executor başlatma, görev dağıtma) baskın, executor eklemek az fark ediyor.
- Bucketing kümede her executor sayısında normal join'den hızlı (%16–35); yerelde fark %18'di. Ama bucketed tabloyu yazmak 18–34 sn, tek seferlik join için toplamda kazanç yok (Doğa'nın bulgusuyla aynı).
- Ham CSV: `reports/3month/benchmarks_defne.csv` (aynı makinedeki yerel süreler de içinde).

**Bu makinede yerel süreler (3 ay):** to_parquet 56,1 sn (`local[*]`, 16 çekirdek), self-join 5,5 sn / bucketed 4,5 sn, Pandas 4,4 sn (tepe bellek 3,8 GB). Bu makinede Pandas 3 ayda Spark kadar hızlı ve belleği rahat yetiyor; "Spark neden gerekli" argümanı 3 aylık tek makine sonucundan çıkmıyor.

### 4. Gerçek bulut kümesi: GCP Dataproc (ilk ölçüm)

Aynı kod (bu dal, `e3a6dc4`), aynı 3 aylık dosyalar, bu sefer gerçek ayrı makinelerde: Dataproc 2.2 (Spark 3.5, YARN), `europe-west1`, 1 master + 3 worker, hepsi `n2-standard-2` (2 vCPU, 8 GB), 50 GB pd-standard disk. Veri Cloud Storage'da (`DATA_DIR=gs://...`). Executor sayısı `SPARK_CONF` ile 1/2/3 (her biri 2 çekirdek, 4 GB). Tek tekrar. Ham CSV: `reports/3month/benchmarks_dataproc.csv`.

| adım | 1 exec | 2 exec | 3 exec | T1/T3 | (simüle küme T1/T3) |
|---|---|---|---|---|---|
| TSV → Parquet | 734,9 sn | 423,8 sn | 309,6 sn | **2,37x** | 2,12x |
| bucketed tablo yazma | 145,1 sn | 82,1 sn | 75,1 sn | 1,93x | 1,83x |
| revert self-join | 62,3 sn | 44,3 sn | 36,9 sn | **1,69x** | 1,33x |
| revert self-join (bucketed, 0 shuffle) | 51,8 sn | 38,4 sn | 33,3 sn | 1,55x | ~1,0x |

Sayılar her koşuda aynı (10.480.802 revizyon, 555.880 revert).

- Gerçek kümede ölçekleme simüle kümeden daha iyi: Parquet 3 kat kaynakla 2,37 kat, self-join 1,69 kat (simülede 1,33). Düğümler artık CPU ve diski paylaşmıyor; ayrıca iş daha uzun sürdüğü için sabit maliyetlerin payı küçük.
- Mutlak süreler simüle kümeden ve yerelden çok daha uzun (aynı 2 çekirdekle Parquet 735 sn'ye karşı 179 sn). Muhtemel nedenler: `n2-standard-2`'nin 2 vCPU'su tek fiziksel çekirdeğin iki thread'i; 50 GB pd-standard diskin okuma/yazma hızı çok düşük (Google da bu konuda uyarıyor); veri ağ üzerinden Cloud Storage'dan okunup yazılıyor. Bunları ayrı ayrı ölçmedik.
- Bucketed join her executor sayısında daha hızlı (%10–17), ama simülede gördüğümüzden (%16–35) büyük değil. "Gerçek ağda bucketing'in kazancı artar" beklentisi 3 aylık veride doğrulanmadı; bu boyutta shuffle edilen veri küçük, süreyi disk ve Cloud Storage erişimi belirliyor olabilir.
- Maliyet: küme ~50 dakika açık kaldı, deneme kredisinden düştü.

**Dataproc'ta tekrar çalıştırmak için dikkat (bize çıkan sorunlar):**
1. Yeni projelerde varsayılan hizmet hesabının yetkisi yok, küme kurulmuyor. `roles/dataproc.worker` (proje) ve bucket'ta `roles/storage.objectAdmin` verin.
2. Dataproc 2.2 kümeleri varsayılan olarak sadece iç IP'li; makineler GitHub'a çıkamıyor. Kodu Cloud Shell'den bucket'a kopyalayıp master'da oradan alın (`gcloud storage cp -r`).
3. YARN'da executor sayısı `spark.cores.max` ile değil `spark.executor.instances` ile ayarlanır: `SPARK_MASTER=yarn SPARK_CONF="spark.dynamicAllocation.enabled=false;spark.executor.instances=N;spark.executor.cores=2;spark.executor.memory=4g"`, betikler `spark-submit` ile.
4. Kümeyi `--max-idle=1h` ile kurun ve iş bitince silin.

### Sıradaki / konuşulacaklar

1. Ölçümleri 3 tekrarla yenilemek (`REPS=3`), simülede ve Dataproc'ta; Dataproc'ta daha hızlı disk (pd-balanced / daha büyük disk) ile tekrar.
2. Veriyi büyütmek: 1 yıl yapıldı (yukarıda), sırada 2 ve 5 yıl.
3. **Kavga tanımı:** şu anki tanım (aynı gün karşılıklı ≥1 revert, geçici hesap/IP dahil) vandalizm temizliğini de "edit war" sayıyor. Graftaki merkezi düğümlerin devriye hesaplarına benzemesi ve controversial listesiyle düşük eşleşme muhtemelen bundan. → v2 önerisi yukarıda ("Kavga (edit war) tanımı v2"); ekipçe karar verilmeli.
4. Kafka yük testini 3RR düzeltmesiyle tekrar koşmak.

---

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
5. Progress report'u yazmak.
6. Graf sızıntısı konusunu ekiple konuşmak: ML'de PageRank kalacak mı?
7. Proposal'daki `[...]` boşluklarını doldurmak (dosya adı, boyut gibi).

## `reports/3month/` içeriği

`ml_eval.csv` (08b sonuçları), `stream_metrics.csv` ve `run_stream.log` (Kafka testi), `benchmarks.csv` ve `bench_*.png` (süre ölçümleri), `ml_eval_all.png` ve `ml_eval_onset.png` (ML grafikleri), `controversial_validation.csv`, ve ilgili `run*.log` dosyaları.

## Çok düğümlü çalıştırma (simüle küme ve bulut)

`src/common.py` artık üç ortam değişkeniyle kümeye bağlanabiliyor (yerel kullanım değişmedi):

- `SPARK_MASTER=spark://spark-master:7077` → kümeye bağlan (`LOCAL`/`CORES` verilmişse onlar önceliklidir; hiçbiri yoksa Dataproc'taki gibi YARN varsayılanı kullanılır)
- `SPARK_CONF="k=v;k=v"` → ek Spark ayarları (ör. executor sayısını sınırlamak için `spark.cores.max`)
- `DATA_DIR=gs://...` / `hdfs://...` → bucketed tablonun warehouse'u da bu adrese yazılır (eskiden `os.path.abspath` bunu bozuk bir yerel yola çeviriyordu)

**Simüle küme (tek makinede Docker, 1 master + 3 worker × 2 çekirdek).** Raporda "tek makinede simüle edilmiş" diye belirtin: düğümler aynı CPU'yu ve diski paylaşıyor, aralarında gerçek ağ yok. Docker Desktop açık ve WSL entegrasyonu Ubuntu için açık olmalı. Repo klasöründe:

```
export HOST_UID=$(id -u)
docker compose -f docker-compose.cluster.yml up -d --build
docker compose -f docker-compose.cluster.yml exec driver bash scripts/cluster_bench.sh
docker compose -f docker-compose.cluster.yml down
```

`cluster_bench.sh` Parquet dönüşümünü ve revert self-join'ini (normal + bucketed) 1, 2 ve 3 executor ile çalıştırıp `results/benchmarks.csv`'ye `cluster-sim-<N>exec` etiketiyle yazar. Yerel çalıştırmayla aynı anda çalıştırmayın (Derby metastore tek kullanıcılı).
