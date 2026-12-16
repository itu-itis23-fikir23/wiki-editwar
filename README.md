# defne/cluster: kavga tanımı v2, 1 yıllık veri, tahmin, gerçek zamanlı akış, simüle küme ve GCP Dataproc

Bu dal `doga/duzeltmeler`'den açıldı. Doğa'nın aşağıdaki README'si olduğu gibi duruyor; bu bölüm sadece bu dalda eklenenleri anlatıyor.

## Buradan başla (özet)

**Ne değişti:**
- **Veri** 2026-11 snapshot'ına geçti ve **1 yıla** (Aralık 2025 – Kasım 2026) büyütüldü: 6,8 GB bz2, 43,5 GB açılmış, 42,7 M makale revizyonu.
- **Kavga tanımı v2:**
  - vandalizm temizliği hariç;
  - 24 saatlik revert zinciri;
  - bir kullanıcı en az 2 kez geri alıp en az 2 kez geri alınmış olmalı.
  - İki gerçek kaynakla doğrulandı: WP:AN3 şikâyetleri ve "edit warring" engellemeleri. Bulunan kavgaların doğrulanma oranı D0'ın ~3 katı.
- **İki tahmin sorusu** (son 4 ay, ayrı ayrı ve sadece geçmişle eğitilerek test edildi):
  1. **Yarın kavga olacak mı?** Yeni kavgada en iyi model rastgeleye göre 14×, devam eden kavgada 38×; basit kuralın ~3 katı. Gerçek kavgalar (v2) eski tanımın (D0) yakaladıklarından daha tahmin edilebilir.
  2. **İlk karşılıklı revert edit war'a dönüşecek mi?** Taban %13,6, en riskli %5'te %35 isabet. En güçlü işaret: karşı tarafın ne kadar hızlı geri koyduğu.
- **Graf v2:** sadece gerçek kavgalardan kuruldu. Kavga başına ortanca 4 kişi var. Kullanıcıların %11'i kavgaların %95'inde yer alıyor.
- **Kafka akışı v2:** olay olay zincir izleme, erken uyarı (ESC) ve kavga ilanı (WAR). Çevrimdışıyla birebir aynı sonuç veriyor; uyarı gecikmesi 1–3 sn, işleme hızı ~19 bin olay/sn.
- **Bir sızıntı yakalandı ve düzeltildi.** Kavgalı günler artık savaşın ilan edildiği andan sayılıyor. Ayrıntısı aşağıda.

**Takımın dosyalarında değişenler:** sadece iki küçük ek, ikisi de varsayılan davranışı değiştirmiyor:
- `08b_ml_eval.py`'ye `--calm-days` seçeneği eklendi (varsayılan 14 = eski davranış).
- Daha önceki 3RR düzeltmesi (`04`, `05`, `06`; aşağıda).

Gerisi yeni dosyalar: `01b`, `04a`, `04b`, `05b`, `06b`, `07b`, `12`, `12b`, `13`, `scripts/run_level.sh`, `scripts/stream_v2_demo.sh`.

**GitHub'da olmayanlar:** veri ve ara çıktılar (`runs/`, `data/`). Çok büyükler ve `.gitignore`'da. Sonuç sayılarının hepsi bu README'de, doğrulama verileri `reference/` altında: `an3_reports.csv`, `block_log.csv`, `controversial_issues.txt`. Kafka'nın kendisi Docker imajından geliyor (`docker compose up -d`).

**Baştan üretmek için** (WSL/Linux; ~1 saat, 16 çekirdekte):

```bash
# 1) 12 aylık veriyi indir (~6,8 GB)
mkdir -p runs/snap2026-11/raw_all && cd runs/snap2026-11/raw_all
for M in 2025-12 $(seq -f "2026-%02g" 1 11); do
  wget -c https://dumps.wikimedia.org/other/mediawiki_history/2026-11/enwiki/2026-11.enwiki.$M.tsv.bz2; done
cd -
# 2) temel pipeline (Parquet, revert'ler, D0, Pandas karşılaştırması)
bash scripts/run_level.sh 1y "2025-12 $(seq -s ' ' -f '2026-%02g' 1 11)"
# 3) kavga tanımı v2 (AN3 ve engelleme dosyaları reference/ altında hazır)
export PYTHONPATH=src DATA_DIR=runs/1y RESULTS_DIR=runs/1y/results SIZE_LABEL=1y LOCAL=1 DRIVER_MEM=24g
python src/01b_revert_meta.py
python src/04a_enrich_reverts.py
python src/04b_editwar_v2.py --an3 reference/an3_reports.csv --blocks reference/block_log.csv --as-default
# 4) tahmin, graf
python src/08b_ml_eval.py --mode onset --folds 4 --test-days 30
python src/08b_ml_eval.py --mode onset --calm-days 7 --folds 4 --test-days 30
python src/08b_ml_eval.py --mode all --folds 4 --test-days 30
python src/13_escalation.py
python src/07b_graph_v2.py
# 5) gerçek zamanlı akış (Docker Desktop açık olmalı)
docker compose up -d && bash scripts/stream_v2_demo.sh 10000 && docker compose stop
```

**Bulut ve ölçekleme (ayrıntı: "Ölçeklenebilirlik" bölümü):**
  - 1 yıllık pipeline'ın tamamı GCP Dataproc'ta aynı sonuçlarla çalıştı (91,5 dk).
  - Executor 1→4: Parquet 2,3×, join 1,9× hızlanıyor.
  - Bucketing join'i %17–40 hızlandırıyor.
  - HDFS, Cloud Storage'dan %19 daha hızlı.
  - Tek makinede `local[1→16]`: join 4,6×, Parquet 5,5×.
  - Parquet sorgusu TSV.bz2'den ~600× hızlı.
  - Kafka gecikmesi 100–10.000 olay/sn'de 0,6–2,4 sn (p50).

**Sırada:**
- Pandas'ın belleğinin bittiği noktayı göstermek (4–5 yıllık stres testi ya da bellek eğrisinden tahmin),
- final raporu.

---

## Kavga (edit war) tanımı v2 ve 1 yıllık veri

Bu bölümdeki her şey yeni dosyalarla yapıldı (tek istisna: `08b_ml_eval.py`'ye varsayılanı değiştirmeyen `--calm-days` seçeneği). Eski tanım (`04_editwar.py`, aşağıda **D0**) olduğu gibi çalışmaya devam ediyor, karşılaştırmalar ona göre.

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

### Doğrulama verisi: iki bağımsız "cevap anahtarı"

Tanımları tahminle değil, insanların "burada edit war vardı" diye karara bağladığı vakalarla ölçtük. İki kaynak kullanıldı.

**1. WP:AN3 şikâyetleri (`src/12_an3_groundtruth.py`).** Wikipedia'da edit war yapan biri "Administrators' noticeboard/Edit warring" panosuna şikâyet ediliyor ve bir yönetici karar veriyor (Blocked, Page protected, No violation …). Betik arşivleri (`3RRArchive501`–`514` ve canlı sayfa) API'den indiriyor. Her şikâyetten sayfa adı, şikâyet edilen kullanıcı, sonuç, zamanlar ve **şikâyette listelenen revert'lerin revizyon numaraları** çıkarılıyor. 1 yıllık pencerede 845 şikâyet var. 814'ü bizim veride bir makaleyle eşleşiyor (770 farklı sayfa). Sonuç dağılımı: 562 blocked, 141 protected, 39 no violation, gerisi warned/stale/….

**2. Engelleme kaydı (`src/12b_block_log.py`).** MediaWiki History dump'ında engelleme olayları var ama sebep alanı boş. Bu yüzden 25.11.2025–10.12.2026 arasındaki **155.329 engellemenin tamamı** sebepleriyle birlikte API'den (`list=logevents`) alındı ve sebebe göre sınıflandı:

| sock | vandal | disrupt | spam | other | username | **editwar** | filter |
|---|---|---|---|---|---|---|---|
| 73.865 | 26.970 | 19.611 | 18.959 | 8.757 | 3.559 | **1.919** | 1.689 |

"Edit warring / 3RR" sebepli 1.919 engellemenin 551'i kısmi, yani kişi sadece kavga ettiği sayfadan engellenmiş ve kayıtta o sayfanın adı yazıyor. Bu ikinci cevap anahtarı AN3'e hiç gelmeyen kavgaları da kapsıyor. **Ulaşılabilir vaka**, engellenen kişinin engelden önceki 3 gün içinde veride en az bir identity revert'i olan engelleme demek. Kısmi engelde sadece o sayfa sayılıyor.

**Ölçümün tavanı:** AN3'te listelenen revert'lerin sadece %55'i veride "identity revert" (sayfayı birebir eski haline döndüren düzenleme) olarak görünüyor; gerisi kısmi geri almalar. En az bir revert'i görünen şikâyetlerin oranı %82,2. Edit-warring engellerinin de ancak 847'si (pandas eşlemesi) veya 973'ü (Spark eşlemesi, aşağıya bakın) ulaşılabilir. Revert'leri identity revert'ten çıkaran hiçbir tanım bu tavanı geçemez.

Ölçülen üç şey:
- **AN3 recall:** şikâyet edilen sayfada, listelenen revert'lerin zamanı ±1 gün içinde (revert bulunamazsa şikâyet zamanı −3/+1 gün) bir kavga bulunuyor mu?
- **Engel recall:** edit-warring sebebiyle engellenen kişi, engelden önceki 3 günde geri alma yaptığı (kısmi engelde engellendiği) sayfada, kendisinin de katıldığı bir kavga epizotunda görünüyor mu?
- **Teyit edilen (%):** bulunan kavgaların ne kadarı bir AN3 şikâyetiyle örtüşüyor ya da bir katılımcısı epizot sırasında veya 3 gün sonrasına kadar edit-warring engeli yemiş? Kavgaların çoğu hiç şikâyet edilmediği ve engellenmediği için bu sayı kesinliğin (precision) **alt sınırı**. Mutlak değeri değil, tanımlar arasındaki fark anlamlı.

### Denenen tanımlar (1 yıl)

Deneme tezgâhı `04a`'nın dışa aktardığı zenginleştirilmiş revert tablosu üzerinde pandas ile kuruldu. Seçilen tanım sonra Spark'a (`04b`) aktarıldı ve aynı sayıları verdi.

Tanımların ortak parçaları:
- **Zincir (epizot):** bir sayfada aralarında 24 saatten uzun boşluk olmayan revert'ler.
- **k:** epizotta en az bir kullanıcının hem en az k kez geri alması hem en az k kez geri alınması. Kime karşı olduğu fark etmez.
- **Özet filtresi:** özette ya da araçta açıkça vandalizm/spam/sock temizliği olan revert'ler atılıyor (tanım aşağıda).
- **Vandal-engel filtresi:** geri alınan kişi 7 gün içinde vandalism/spam/username/filter sebebiyle engellendiyse revert atılıyor.

| Tanım | Kavga (birim) | Kavgalı sayfa-gün | AN3 recall | Engel recall | Teyit edilen |
|---|---|---|---|---|---|
| **D0** (aynı takvim günü, iki kişi karşılıklı ≥1) | 48.974 sayfa-gün | 48.974 | 0,768 | 0,909 | %3,6 |
| Sayfa, karşılıklı ≥1, filtresiz | 52.029 | 72.287 | 0,778 | 0,950 | %3,1 |
| Sayfa, karşılıklı ≥1, özet + vandal-engel filtresi | 42.144 | 59.321 | 0,748 | 0,901 | %3,6 |
| Sayfa, k≥1 ve ≥3 revert, özet + vandal-engel filtresi | 32.395 | 50.697 | 0,738 | 0,893 | %4,5 |
| k≥2, filtresiz | 11.906 | 19.846 | 0,636 | 0,779 | %9,1 |
| **v2: k≥2, özet filtresi** | **9.607** | **16.280** | **0,606** | **0,732** | **%10,4** |
| k≥2, özet + vandal-engel filtresi | 8.856 | 15.307 | 0,595 | 0,725 | %11,0 |
| k≥2, özet + vandal-engel + sock-engel filtresi | 7.643 | 13.447 | 0,553 | 0,674 | %11,6 |
| k≥2 veya 3RR (bir kişi ≥4 revert ve en az 1 kez geri alınmış), özet + vandal-engel | 9.702 | 17.220 | 0,614 | 0,747 | %10,4 |
| k≥3, özet + vandal-engel filtresi | 2.698 | 5.163 | 0,394 | 0,512 | %21,9 |
| Çift bazında (aynı iki kişi), her yönde ≥2, daha geniş devriye filtresi (rollback/Twinkle dahil) | 4.194 | 5.870 | 0,391 | – | – |
| Özet + hesap filtresi (deneyimli → yeni/geçici revert'leri at), k≥2 | 3.961 | 6.905 | 0,382 | – | – |
| v2, 12 sa zincir | 8.005 | 10.126 | 0,555 | – | – |
| v2, 48 sa zincir | 10.658 | 25.811 | 0,633 | – | – |

AN3 recall'unun paydası, veride sayfası eşleşen 814 şikâyet. "Teyit edilen" sütunu D0 için sayfa-gün başına, diğerleri için epizot başına.

**Okuma:**
- **Kavganın yoğunluğu en güçlü ayırt edici özellik.** Toplam 2 revert'lik karşılıklı alışverişlerin %1,3'ü bir AN3 şikâyetine denk geliyor, 4 revert'liklerin %4,7'si, 10+ revert'liklerin %11'i.
- **1-1'i kabul eden her tanım çok gevşek.** Hepsini yakalıyor (engel recall %90–95) ama teyit oranı %3–4,5'te kalıyor. Elle bakınca bunların çoğu tek seferlik bir anlaşmazlık: biri geri alıyor, öteki bir kez geri koyuyor, bitiyor.
- **k≥3 çok sıkı.** Teyit oranı iki katına çıkıyor ama gerçek kavgaların yarısı kaçıyor (engel recall 0,51).
- **Yoğunluğu çift yerine sayfa düzeyinde aramak kritik.** "Aynı iki kişi her yönde ≥2" recall'u 0,39'a düşürüyor. Bir kişinin birden çok kişiye karşı savaşması (AN3'teki tipik durum) ancak sayfa düzeyinde yakalanıyor (0,61).
- **Hesap türüne göre filtre işe yaramıyor.** "Deneyimli editör yeni/geçici hesabı geri aldıysa vandalizmdir" kuralı bütün revert'lerin %62'sini atıyor ve AN3 recall'unu 0,38'e düşürüyor. Sebebi: AN3'te şikâyet edilenlerin %32'si geçici hesap. "Deneyimli ile yeni hesap" kavgası çoğu zaman gerçek bir edit war. Yeni hesabın iyi niyetli mi vandal mı olduğunu hesap türü değil, düzenlemenin kendisi ayırıyor. Hesap bilgisi tahmin modelinde **özellik** olarak kullanılacak, etiketi belirleyen bir filtre olarak değil.
- **Vandal-engel filtresi küçük bir iyileşme sağlıyor.** Epizotların %8'ini atıyor, teyit oranını 10,4'ten 11,0'a çıkarıyor, recall'dan ~1 puan götürüyor. Atılan örneklerin çoğu gerçekten spam/vandalizm (aynı YouTube linkini ekleyen hesaplar, "anchor text" spamı), ama bazıları sonradan engellenmiş birinin gerçek kavgası. Ayrıca **sonradan gelen bilgiyi** kullanıyor (engel revert'ten sonra geliyor). Bu yüzden varsayılan değil, `--block-filter` ile açılabilen bir seçenek.
- **Sock-engel filtresi önerilmiyor.** Kukla hesaplar sık sık gerçek edit war yapıyor (engel kaçırarak kavgaya devam etmek). Bu filtre engel recall'undan 5 puan götürüyor.
- **24 saatlik zincir iki komşusunun arasında kalıyor** ve 3RR'ın 24 saatiyle tutarlı.

**Elle kontrol** (iki tarafın düzenleme özetleri tek tek okundu):
- **v2, 26 rastgele epizot (12 + 14):** 20'si açık içerik kavgası. Bazı özetler bunu kendisi söylüyor ("Please stop the war", "can u stop editing it back to ur own liking", "page requires protection", kaynak tartışmaları). 3'ü özetsiz vandalizm ya da troll hesapları (filtreye takılmamış), 3'ü belirsiz (özetler gizlenmiş ya da boş). Kabaca **%75–85 kesinlik**.
- **D0'ın 1-1 örnekleri (15):** çoğu tek seferlik bir anlaşmazlık. Birkaçı yeni hesapların vandalizmini geri koyması.
- **k=1 ve ≥3 revert olup v2'nin dışında kalanlar (10):** çoğu "A geri alır, B geri koyar, A tekrar geri alır" ve orada biter. Bir kısmı spam. 2–3'ü başlayan ama tırmanmayan gerçek anlaşmazlık.

**Neden v2?** Teyit oranı, D0'a göre **~3 kat** (%3,6 → %10,4). Engel recall'u 0,91'den 0,73'e iniyor. Bu, ulaşılabilir edit-warring engellerinin dörtte üçünü yakalamak demek. Daha gevşek tanımlar teyit oranını yarıdan fazla düşürüyor, daha sıkı tanımlar gerçek kavgaların yarısını kaçırıyor. Tek bir sayıyla göstermek için kaba bir hesap: elle kontrolde v2'nin kesinliği ~%80, teyit oranı %10,4. Bu ~7,7 katlık oran tanımlar arasında aşağı yukarı sabitse D0'ın kesinliği ~%28, k≥1/≥3'ünki ~%35, k≥3'ünki ~%100 çıkar. Engel recall'uyla birlikte tahmini F1 yaklaşık şöyle: D0 0,42, k≥1/≥3 0,50, **v2 0,76**, k≥3 0,68. Bu varsayım kaba (D0'ın birimi sayfa-gün, ötekilerin epizot), ama sıralama elle kontrolle tutarlı.

### Tanım v2 (`src/04b_editwar_v2.py`)

1. Botların yaptığı ya da maruz kaldığı revert'ler atılır (D0 ile aynı).
2. **Açıkça vandalizm/spam/sock temizliği olan revert'ler atılır.** Geri alan düzenlemenin özetinde `vandal`, `rvv`, `spam`, `test edit`, `nonsense`, `non-constructive`, `sock`, `block evasion`, `LTA`, `WP:BMB`, `WP:DENY` ya da `gibberish` geçiyorsa, veya düzenleme Huggle / AntiVandal / WikiShield / CVPI (Interceptor) gibi vandalizm devriyesi araçlarıyla yapıldıysa. Özette "good faith" / "AGF" geçiyorsa vandalizm sayılmaz.
   - Rollback, Twinkle, RedWarn ve Ultraviolet tek başına vandalizm sayılmaz, çünkü içerik kavgalarında da kullanılıyorlar. Örneğin AN3'te rollback ile kavga eden ve bu yüzden rollback yetkisi alınan bir kullanıcı var.
3. Bir sayfanın kalan revert'leri zamana göre sıralanır. Aralarında **24 saatten uzun boşluk** olmayanlar tek bir epizottur. Takvim günü sınırı yoktur.
4. Epizotta **en az bir kullanıcı hem en az 2 kez geri aldıysa hem de en az 2 kez geri alındıysa** epizot bir edit war'dır. Yani en az iki tur karşılıklı üstüne yazma var. Karşı tarafın tek kişi olması gerekmez.
5. Kavgalı sayfa-günler (`conflict_page_days_v2`, tahmin modelinin etiketi): savaşın **ilan edildiği** günden (bir kullanıcının 2. kez geri alıp 2. kez geri alındığı an, `esc_ts`) epizotun bittiği güne kadar her gün.
   - **Neden ilk revert'ten değil?** Bir epizotun savaş olup olmadığı ancak 2. tur geldiğinde belli oluyor. İlk revert'in gününü de "kavgalı" saymak o günün etiketine geleceği sızdırıyordu.
   - Savaşların %39'unda ilan, ilk revert'ten sonraki bir takvim gününde oluyor. İlk revert ile ilan arasındaki süre medyan 5,6 saat, %90'ı 29 saatten kısa.
   - Bu sızıntı "all" modunda random forest'a AP 0,61 kazandırmıştı, oysa D0 ile aynı model 0,04'te kalıyordu. Fark buradan geliyor.
   - Tespit/doğrulama ölçümleri (AN3, engeller) epizotun tam aralığını (ilk revert → bitiş) kullanıyor. `--label-days full` eski (sızdıran) gün etiketini verir.

**1 yıllık sonuç:** 9.607 edit war epizotu, 8.310 sayfa. Kavgalı sayfa-gün sayısı nedensel etiketle 11.810, ilk revert'ten sayılınca 16.280 (aşağıdaki tablolardaki sayfa-gün sütunları bu ikincisi). D0'da bu sayılar 48.974 sayfa-gün ve 37.513 sayfaydı. Epizotların medyan süresi 12 saat, %90'ı 1,7 günden kısa. Spark sürümü pandas'taki deneme tezgâhıyla birebir aynı sayıları veriyor. Bot dışı geri alma işlemlerinin %20,8'i vandalizm/spam/sock temizliği olarak atılıyor.

`04b` kendi değerlendirmesini de yazıyor (`results/editwar_v2_eval.csv`):
- AN3'te paydası sadece en az bir revert'i olan sayfalara ait şikâyetler (793), bu yüzden recall biraz yüksek çıkıyor: D0 0,801, v2 0,631. Örtüşme D0'da %1,68, v2'de %5,23.
- Engel doğrulamasında kullanıcı adı → kullanıcı eşlemesi `revisions` tablosundaki kullanıcı adlarıyla yapılıyor. Bu, deneme tezgâhındaki eşlemeden (düzenleme özetlerinden çıkarılmıştı) daha eksiksiz. Bu yüzden ulaşılabilir vaka 847 yerine ~973, recall 0,72 civarı.
- `--block-filter` açıkken: 8.851 epizot, AN3 recall 0,619, engel recall 0,715.

### Bilinen sınırlar

- Kısmi geri almalar (identity olmayan revert'ler) hiç görünmüyor. Bu D0 için de geçerli ve AN3'ün %18'ini baştan kaçırmamıza neden oluyor.
- Vandalizm filtresi özete ve araca bakıyor. Özet yazmadan vandalizm yapan hesaplar (troll kullanıcı adları gibi) kalabiliyor.
- Sayfa sıralaması (kavga günü sayısı) hâlâ çok düzenlenen sayfaları öne çıkarıyor (*Deaths in 2026*, *2026*, *WrestleMania 42* …). List_of_controversial_issues ile eşleşme her tanımda ~%0–6. Bu liste uzun vadeli konulardan oluşuyor ve bu sayfaların çoğu koruma altında, 1 yıllık pencerede kavga az oluyor. AN3 sayfalarıyla eşleşme ilk 100'de %13–22.
- AN3 ve engelleme kaydı sadece şikâyet edilen ya da engelle sonuçlanan kavgaları kapsıyor. Teyit oranı kesinliğin alt sınırı; asıl kesinlik tahmini elle kontrolden geliyor (26 örnek, küçük bir örneklem).
- Engelleme kaydı ve AN3 tarihleri farklı snapshot'larda (5 yıl gibi) yeniden indirilmeli; betikler `--from/--to` alıyor.

### Çalıştırma (her seviye için, `run_level.sh`'tan sonra)

```bash
export PYTHONPATH=src DATA_DIR=runs/1y RESULTS_DIR=runs/1y/results SIZE_LABEL=1y LOCAL=1 DRIVER_MEM=24g
python src/01b_revert_meta.py            # revert'e karışan revizyonların etiket/özet/grup bilgisi (~3 dk, 1 yıl)
python src/04a_enrich_reverts.py         # zenginleştirilmiş revert tablosu + page_stats (~1 dk)
python src/12_an3_groundtruth.py --from 2025-11-25 --to 2026-12-05 --out reference/an3_reports.csv   # bir kez (~2 dk)
python src/12b_block_log.py --from 2025-11-25 --to 2026-12-10 --out reference/block_log.csv           # bir kez (~20 dk)
python src/04b_editwar_v2.py --an3 reference/an3_reports.csv --blocks reference/block_log.csv [--block-filter] [--as-default]
```

`--as-default`, 07_graph.py ve 08_ml.py'nin okuduğu `parquet/conflict_page_days`'i v2 ile değiştirir (eskisi `conflict_page_days_d0` olarak kalır). O iki betikte hiçbir değişiklik gerekmiyor. `04_editwar.py` tekrar çalıştırılırsa D0'ı geri yazar.

---

## Tahmin sonuçları (1 yıl, kavga tanımı v2)

Bütün sonuçlar `runs/1y` üzerinde, `04b --as-default` ile v2 etiketleri varsayılan yapıldıktan sonra üretildi.

**Test düzeni:** son 4 ay (Ağustos–Kasım 2026) ayrı ayrı test edildi. Her ay için model sadece o aydan önceki verilerle eğitildi (rolling-origin). Sonuçlar 4 ayın birleşimi.

**Metrikler:** %95 güven aralıkları sayfa bazlı bootstrap ile hesaplandı (300 tekrar). Accuracy kullanılmadı. Olaylar çok nadir; örneğin yeni kavgada adayların %99,76'sı negatif. Bu yüzden her şeye "kavga yok" diyen bir model bile %99,76 accuracy alır. Onun yerine kullanılanlar:
- **AP** (PR eğrisi altındaki alan): nadir olayı ne kadar iyi sıraladığı.
- **lift@k:** en riskli k tahminde, rastgeleye göre kaç kat fazla gerçek olay olduğu.
- **"İlk 200'de doğru"** = lift@200 × taban oran × 200.

### Önemli düzeltme: gelecek sızıntısı

İlk denemede kavgalı günler epizotun ilk revert'inden başlatılmıştı. Bir epizotun savaş olup olmadığı ise ancak 2. tur geldiğinde belli oluyor. Bu sızıntıyla "kavga yarın sürer mi" sorusunda random forest **AP 0,61** aldı; aynı model D0 ile 0,04'te kalıyordu.

Etiket "savaşın ilan edildiği andan itibaren" (`esc_ts`) olarak düzeltildi (bkz. Tanım v2, madde 5). Aşağıdaki bütün v2 sonuçları düzeltilmiş etiketlerle.

### Soru 1: Bir sayfada yarın edit war olacak mı? (`08b_ml_eval.py`)

Adaylar: son 7 günde en az bir revert'i olan sayfa-günler. Öznitelikler t gününün sonuna kadar olan bilgiden hesaplanıyor, etiket t+1 gününden geliyor.

| Görev | Test satırı | Gerçek olay | Taban oran | Basit kural¹ AP | LR AP | **RF+user AP** [%95 GA] | Rastgeleye göre | İlk 200'de doğru |
|---|---|---|---|---|---|---|---|---|
| Yeni kavga, 14 gün sakin (`--mode onset`) | 530.505 | 1.276 | %0,24 | 0,011 | 0,020 | **0,034** [0,030–0,040] | 14× | ~18 |
| Yeni kavga, 7 gün sakin (`--calm-days 7`) | 532.290 | 1.307 | %0,25 | 0,012 | 0,022 | **0,034** [0,030–0,039] | 13× | ~19 |
| Kavga yarın sürer mi (`--mode all`) | 540.004 | 2.003 | %0,37 | 0,041 | 0,094 | **0,140** [0,126–0,157] | 38× | ~94 |

¹ Basit kural: son 3 gündeki revert sayısına göre sırala. "All" modunda "bugün kavga varsa yarın da var" (persist) kuralı da var: AP 0,057.

- **Random forest basit kuralın ~3 katı iyi.** Güven aralıkları çakışmıyor, 4 ayın hepsinde aynı sonuç.
- **Kullanıcı geçmişi öznitelikleri** (editörlerin bu güne kadarki revert sayısı) RF'ye küçük bir katkı yapıyor (0,031 → 0,034).
- **14 ile 7 gün sakinlik arasında fark yok.** 8–14 gün önceki bir kavga, yeni kavgayı daha tahmin edilebilir yapmıyor.
- **Yorum:** önceliklendirme için faydalı ("bugün şu 200 sayfaya bak" denirse rastgeleye göre ~37 kat fazla kavga yakalanır), ama tek başına bir alarm sistemi değil (ilk 200'ün ~%91'i boşa çıkıyor).

**Eski tanımla (D0) karşılaştırma.** Aynı betik, aynı aylar, sadece etiket farklı:

| | D0 taban | D0 en iyi AP | D0 rastgeleye göre | **v2 en iyi AP** | **v2 rastgeleye göre** |
|---|---|---|---|---|---|
| Yeni kavga (14 gün) | %0,56 | 0,018 | 3,3× | **0,034** | **14×** |
| Kavga yarın sürer mi | %0,73 | 0,038 | 5,2× | **0,140** | **38×** |

v2 hem mutlak hem göreli olarak **daha tahmin edilebilir**. D0'da "bugün kavga varsa yarın da var" kuralı neredeyse rastgele seviyede (AP 0,015, taban 0,0073): D0'ın "kavgaları" ertesi güne taşmıyor, tek seferlik olaylar gibi davranıyor. Gerçek kavgalar ise öncesinde işaret veriyor (sayfa ısınıyor, aynı kişiler geri dönüyor). Doğru etiket hem daha geçerli hem daha öğrenilebilir.

### Soru 2: İlk karşılıklı revert edit war'a dönüşecek mi? (`13_escalation.py`)

**Tetik:** bir revert zincirinde bir kullanıcının ilk kez hem geri alıp hem geri alındığı an ("A, B'yi geri aldı; B de A'yı geri aldı"). 1 yılda 66.082 tetik var.

**Etiket:** zincir 24 saat içinde v2 edit war'ı olarak ilan edildi mi? **Öznitelikler** sadece o ana kadarki revert akışından ve kullanıcı/sayfa meta verisinden hesaplanıyor, yani aynısı Kafka akışında gerçek zamanlı hesaplanabilir:
- zincirin şu ana kadarki hali,
- iki tarafın deneyimi ve yetkileri,
- kullanılan araç ve özet,
- sayfanın ve kişilerin geçmiş kavgaları.

| Model | AP [%95 GA] | ROC-AUC | En riskli %5'te precision / recall | En riskli %10'da precision / recall |
|---|---|---|---|---|
| Rastgele (taban) | 0,136 | 0,50 | 0,136 / 0,05 | 0,136 / 0,10 |
| Zincirdeki revert sayısı | 0,173 [0,161–0,181] | 0,55 | 0,248 / 0,091 | 0,222 / 0,163 |
| Sayfanın son 90 gündeki savaşları | 0,164 [0,155–0,177] | 0,53 | 0,262 / 0,096 | 0,200 / 0,147 |
| Kişilerin son 90 gündeki savaşları | 0,150 [0,142–0,159] | 0,53 | 0,155 / 0,057 | 0,158 / 0,116 |
| Lojistik regresyon | 0,258 [0,245–0,273] | 0,69 | 0,347 / 0,127 | 0,310 / 0,228 |
| Random forest | 0,255 [0,240–0,268] | 0,68 | 0,349 / 0,128 | 0,307 / 0,226 |
| **Gradient boosted trees** | **0,264** [0,248–0,278] | **0,69** | **0,354 / 0,130** | **0,318 / 0,233** |

Test kümesi: 20.488 tetik, 2.789'u (%13,6) dönüşmüş.

- **Üç model de baseline'ların açıkça önünde,** ama kendi aralarındaki farklar güven aralıkları içinde. Sınır modelde değil, bilgide.
- **En önemli öznitelikler** (GBT ve RF önemleri):
  1. karşı tarafın ne kadar hızlı geri koyduğu (`log_secs_to_revert`), açık ara;
  2. iki tarafın düzenleme sayısı ve hesap yaşı;
  3. geri alınan değişikliğin büyüklüğü;
  4. zincirdeki kişi sayısı;
  5. özet uzunluğu, saat, sayfanın son 30 günlük revert hareketi.

**Eğitim süreci:**
- **Lojistik regresyon** her ayda ~10 iterasyonda yakınsıyor (kayıp 0,693 → 0,643).
- **GBT'de** ağaç ekledikçe test kaybı Eylül ve Kasım'da 60 ağaca kadar düşüyor. Ekim'de 30 ağaçta dip yapıp hafifçe yükseliyor (0,748 → 0,751), yani hafif aşırı öğrenme.
- Spark GBT'sinin kaybı LR'nin log-loss'uyla aynı ölçekte değil; sadece eğrinin şekli karşılaştırılmalı.
- RF ve GBT önemleri `results/escalation_importance.csv` içinde.

### Kavga grafı v2 (`07b_graph_v2.py`)

`07_graph.py` bütün revert'leri kullandığı için grafın merkezinde vandalizm devriyeleri çıkıyordu. `07b` aynı NetworkX/GraphFrames hesaplarını sadece v2 edit war epizotlarının içindeki revert'lerle yapıyor.

- **22.756 kullanıcı** en az bir kavgaya karışmış.
- **Kavga başına katılımcı:** medyan 4, %90'ı 8 kişiden az, %99'u 25'ten az. Tipik edit war iki kişilik değil.
- **Kavga başına revert:** medyan 6.
- **Tekrarlayanlar:** kullanıcıların sadece **%10,7'si** 3 veya daha fazla kavgaya karışmış (%2,3'ü 10+). Ama kavgaların **%95,2'sinde** bu "tekrarlayan" kişilerden en az biri var. Bunların kavgacı mı, yoksa kavgaları bastıran deneyimli editörler mi olduğu ayrıca incelenmeli.
- **En büyük "ittifak" topluluğu** (aynı kişiyi aynı kavgada geri alanlar): 232 kişi.

### Gerçek zamanlı akış v2 (`05b_producer_v2.py`, `06b_stream_v2.py`)

`06_stream_alerts.py` değişmedi. Eski akış 24 saatlik kayan pencerelerde "iki yönlü revert" (D0) ve 3RR arıyordu. v2 akışı ise her sayfanın revert zincirini **olay olay** izliyor. Tanım `04b` ile birebir aynı: vandalizm filtresi, 24 saatlik zincir, k≥2.

İki tür uyarı üretiyor:
- **ESC (erken uyarı):** zincirde ilk karşılıklı revert geldiği anda, `13_escalation.py`'nin kaydettiği GBT modeli "24 saatte edit war'a dönüşme" olasılığını hesaplıyor. Öznitelikler akışın kendi durumundan çıkıyor: sayfa ve kişi geçmişi, zincir, mesajdaki kullanıcı bilgileri.
- **WAR (ilan):** bir kullanıcı 2. kez geri alıp 2. kez geri alındığı anda.

**Çalışma düzeni.** Durum, Spark Structured Streaming'in `foreachBatch`'i içinde sürücüde tutuluyor. Kafka anahtarı `page_id`, bu yüzden bir sayfanın olayları sırasıyla geliyor.

**Demo düzeni.** Ağustos–Kasım 2026 yeniden akıtılıyor:
- Ağustos–Eylül sadece durumu ısıtıyor; sayfa ve kişi geçmişi bu sürede kuruluyor.
- Ekim–Kasım skorlanıyor.
- Model sadece 1 Ekim öncesi tetiklerle eğitildi.

**Kafka'sız test** (`--source dir`, 2 çekirdek; 480.075 olay, 25 batch):

| | Sonuç |
|---|---|
| WAR uyarısı (Eki–Kas) | **1.458**: çevrimdışı `04b` ile **birebir aynı** |
| ESC tetiği | **9.813**: çevrimdışı ile **birebir aynı** |
| Akıştaki ESC skorlarının başarısı | AP 0,252; en riskli %5'te precision 0,342 (taban 0,139). Çevrimdışı `13` ile aynı seviye |
| İşleme hızı | ~14.000 olay/sn (sadece batch işleme süresi) |

**Kafka ile** (`scripts/stream_v2_demo.sh 10000`; WSL, 16 çekirdek, tek düğümlü Kafka, 3 partition, saniyede 10.000 olay):

| | Sonuç |
|---|---|
| Gönderilen olay | 480.075 (48 sn, ort. 9.999/sn) |
| İşleme hızı | 18.921 olay/sn (25 batch) |
| WAR uyarısı | 1.458, çevrimdışıyla birebir aynı |
| WAR gecikmesi (Kafka'ya giriş → uyarı) | p50 1,4 sn · p95 2,3 sn · en kötü 2,7 sn |
| ESC uyarısı (model skoru dahil) | 9.813, çevrimdışıyla birebir aynı |
| ESC gecikmesi | p50 2,4 sn · p95 3,3 sn · en kötü 3,6 sn |
| Akıştaki ESC başarısı | AP 0,252; en riskli %5'te precision 0,329 (taban 0,139) |

En riskli 10 tetiğin 7'si gerçekten edit war'a dönüştü (ör. *Grok (chatbot)*, *Colorado*, *Rick Allen (politician)*, *Hurricane Nate*). Gecikmenin çoğu 2 saniyelik mikro-batch tetiğinden geliyor. ESC'deki ek ~1 saniye, her batch'te GBT modelinin Spark üzerinde çalıştırılması.

```bash
docker compose up -d                       # Kafka
bash scripts/stream_v2_demo.sh 10000       # gerekirse önce modeli eğitir, topic açar, dinleyici + üretici
```

### Çalıştırma

```bash
export PYTHONPATH=src DATA_DIR=runs/1y RESULTS_DIR=runs/1y/results SIZE_LABEL=1y LOCAL=1 DRIVER_MEM=24g
python src/04b_editwar_v2.py --an3 reference/an3_reports.csv --blocks reference/block_log.csv --as-default
python src/08b_ml_eval.py --mode onset --folds 4 --test-days 30                   # ~8 dk (16 çekirdek)
python src/08b_ml_eval.py --mode onset --calm-days 7 --folds 4 --test-days 30
python src/08b_ml_eval.py --mode all --folds 4 --test-days 30
python src/13_escalation.py                                                       # ~5 dk
python src/07b_graph_v2.py
```

D0 karşılaştırması için `parquet/conflict_page_days_d0` geçici olarak `conflict_page_days` yerine konup 08b `RESULTS_DIR=runs/1y/results_d0` ile çalıştırıldı.

---

## Tahmin sonuçları (1 yıl, kavga tanımı v2)

Bütün sonuçlar `runs/1y` üzerinde, `04b --as-default` ile v2 etiketleri varsayılan yapıldıktan sonra üretildi.

**Test düzeni:** son 4 ay (Ağustos–Kasım 2026) ayrı ayrı test edildi. Her ay için model sadece o aydan önceki verilerle eğitildi (rolling-origin). Sonuçlar 4 ayın birleşimi.

**Metrikler:** %95 güven aralıkları sayfa bazlı bootstrap ile hesaplandı (300 tekrar). Accuracy kullanılmadı. Olaylar çok nadir; örneğin yeni kavgada adayların %99,76'sı negatif. Bu yüzden her şeye "kavga yok" diyen bir model bile %99,76 accuracy alır. Onun yerine kullanılanlar:
- **AP** (PR eğrisi altındaki alan): nadir olayı ne kadar iyi sıraladığı.
- **lift@k:** en riskli k tahminde, rastgeleye göre kaç kat fazla gerçek olay olduğu.
- **"İlk 200'de doğru"** = lift@200 × taban oran × 200.

### Önemli düzeltme: gelecek sızıntısı

İlk denemede kavgalı günler epizotun ilk revert'inden başlatılmıştı. Bir epizotun savaş olup olmadığı ise ancak 2. tur geldiğinde belli oluyor. Bu sızıntıyla "kavga yarın sürer mi" sorusunda random forest **AP 0,61** aldı; aynı model D0 ile 0,04'te kalıyordu.

Etiket "savaşın ilan edildiği andan itibaren" (`esc_ts`) olarak düzeltildi (bkz. Tanım v2, madde 5). Aşağıdaki bütün v2 sonuçları düzeltilmiş etiketlerle.

### Soru 1: Bir sayfada yarın edit war olacak mı? (`08b_ml_eval.py`)

Adaylar: son 7 günde en az bir revert'i olan sayfa-günler. Öznitelikler t gününün sonuna kadar olan bilgiden hesaplanıyor, etiket t+1 gününden geliyor.

| Görev | Test satırı | Gerçek olay | Taban oran | Basit kural¹ AP | LR AP | **RF+user AP** [%95 GA] | Rastgeleye göre | İlk 200'de doğru |
|---|---|---|---|---|---|---|---|---|
| Yeni kavga, 14 gün sakin (`--mode onset`) | 530.505 | 1.276 | %0,24 | 0,011 | 0,020 | **0,034** [0,030–0,040] | 14× | ~18 |
| Yeni kavga, 7 gün sakin (`--calm-days 7`) | 532.290 | 1.307 | %0,25 | 0,012 | 0,022 | **0,034** [0,030–0,039] | 13× | ~19 |
| Kavga yarın sürer mi (`--mode all`) | 540.004 | 2.003 | %0,37 | 0,041 | 0,094 | **0,140** [0,126–0,157] | 38× | ~94 |

¹ Basit kural: son 3 gündeki revert sayısına göre sırala. "All" modunda "bugün kavga varsa yarın da var" (persist) kuralı da var: AP 0,057.

- **Random forest basit kuralın ~3 katı iyi.** Güven aralıkları çakışmıyor, 4 ayın hepsinde aynı sonuç.
- **Kullanıcı geçmişi öznitelikleri** (editörlerin bu güne kadarki revert sayısı) RF'ye küçük bir katkı yapıyor (0,031 → 0,034).
- **14 ile 7 gün sakinlik arasında fark yok.** 8–14 gün önceki bir kavga, yeni kavgayı daha tahmin edilebilir yapmıyor.
- **Yorum:** önceliklendirme için faydalı ("bugün şu 200 sayfaya bak" denirse rastgeleye göre ~37 kat fazla kavga yakalanır), ama tek başına bir alarm sistemi değil (ilk 200'ün ~%91'i boşa çıkıyor).

**Eski tanımla (D0) karşılaştırma.** Aynı betik, aynı aylar, sadece etiket farklı:

| | D0 taban | D0 en iyi AP | D0 rastgeleye göre | **v2 en iyi AP** | **v2 rastgeleye göre** |
|---|---|---|---|---|---|
| Yeni kavga (14 gün) | %0,56 | 0,018 | 3,3× | **0,034** | **14×** |
| Kavga yarın sürer mi | %0,73 | 0,038 | 5,2× | **0,140** | **38×** |

v2 hem mutlak hem göreli olarak **daha tahmin edilebilir**. D0'da "bugün kavga varsa yarın da var" kuralı neredeyse rastgele seviyede (AP 0,015, taban 0,0073): D0'ın "kavgaları" ertesi güne taşmıyor, tek seferlik olaylar gibi davranıyor. Gerçek kavgalar ise öncesinde işaret veriyor (sayfa ısınıyor, aynı kişiler geri dönüyor). Doğru etiket hem daha geçerli hem daha öğrenilebilir.

### Soru 2: İlk karşılıklı revert edit war'a dönüşecek mi? (`13_escalation.py`)

**Tetik:** bir revert zincirinde bir kullanıcının ilk kez hem geri alıp hem geri alındığı an ("A, B'yi geri aldı; B de A'yı geri aldı"). 1 yılda 66.082 tetik var.

**Etiket:** zincir 24 saat içinde v2 edit war'ı olarak ilan edildi mi? **Öznitelikler** sadece o ana kadarki revert akışından ve kullanıcı/sayfa meta verisinden hesaplanıyor, yani aynısı Kafka akışında gerçek zamanlı hesaplanabilir:
- zincirin şu ana kadarki hali,
- iki tarafın deneyimi ve yetkileri,
- kullanılan araç ve özet,
- sayfanın ve kişilerin geçmiş kavgaları.

| Model | AP [%95 GA] | ROC-AUC | En riskli %5'te precision / recall | En riskli %10'da precision / recall |
|---|---|---|---|---|
| Rastgele (taban) | 0,136 | 0,50 | 0,136 / 0,05 | 0,136 / 0,10 |
| Zincirdeki revert sayısı | 0,173 [0,161–0,181] | 0,55 | 0,248 / 0,091 | 0,222 / 0,163 |
| Sayfanın son 90 gündeki savaşları | 0,164 [0,155–0,177] | 0,53 | 0,262 / 0,096 | 0,200 / 0,147 |
| Kişilerin son 90 gündeki savaşları | 0,150 [0,142–0,159] | 0,53 | 0,155 / 0,057 | 0,158 / 0,116 |
| Lojistik regresyon | 0,258 [0,245–0,273] | 0,69 | 0,347 / 0,127 | 0,310 / 0,228 |
| Random forest | 0,255 [0,240–0,268] | 0,68 | 0,349 / 0,128 | 0,307 / 0,226 |
| **Gradient boosted trees** | **0,264** [0,248–0,278] | **0,69** | **0,354 / 0,130** | **0,318 / 0,233** |

Test kümesi: 20.488 tetik, 2.789'u (%13,6) dönüşmüş.

- **Üç model de baseline'ların açıkça önünde,** ama kendi aralarındaki farklar güven aralıkları içinde. Sınır modelde değil, bilgide.
- **En önemli öznitelikler** (GBT ve RF önemleri):
  1. karşı tarafın ne kadar hızlı geri koyduğu (`log_secs_to_revert`), açık ara;
  2. iki tarafın düzenleme sayısı ve hesap yaşı;
  3. geri alınan değişikliğin büyüklüğü;
  4. zincirdeki kişi sayısı;
  5. özet uzunluğu, saat, sayfanın son 30 günlük revert hareketi.

**Eğitim süreci:**
- **Lojistik regresyon** her ayda ~10 iterasyonda yakınsıyor (kayıp 0,693 → 0,643).
- **GBT'de** ağaç ekledikçe test kaybı Eylül ve Kasım'da 60 ağaca kadar düşüyor. Ekim'de 30 ağaçta dip yapıp hafifçe yükseliyor (0,748 → 0,751), yani hafif aşırı öğrenme.
- Spark GBT'sinin kaybı LR'nin log-loss'uyla aynı ölçekte değil; sadece eğrinin şekli karşılaştırılmalı.
- RF ve GBT önemleri `results/escalation_importance.csv` içinde.

### Kavga grafı v2 (`07b_graph_v2.py`)

`07_graph.py` bütün revert'leri kullandığı için grafın merkezinde vandalizm devriyeleri çıkıyordu. `07b` aynı NetworkX/GraphFrames hesaplarını sadece v2 edit war epizotlarının içindeki revert'lerle yapıyor.

- **22.756 kullanıcı** en az bir kavgaya karışmış.
- **Kavga başına katılımcı:** medyan 4, %90'ı 8 kişiden az, %99'u 25'ten az. Tipik edit war iki kişilik değil.
- **Kavga başına revert:** medyan 6.
- **Tekrarlayanlar:** kullanıcıların sadece **%10,7'si** 3 veya daha fazla kavgaya karışmış (%2,3'ü 10+). Ama kavgaların **%95,2'sinde** bu "tekrarlayan" kişilerden en az biri var. Bunların kavgacı mı, yoksa kavgaları bastıran deneyimli editörler mi olduğu ayrıca incelenmeli.
- **En büyük "ittifak" topluluğu** (aynı kişiyi aynı kavgada geri alanlar): 232 kişi.

### Çalıştırma

```bash
export PYTHONPATH=src DATA_DIR=runs/1y RESULTS_DIR=runs/1y/results SIZE_LABEL=1y LOCAL=1 DRIVER_MEM=24g
python src/04b_editwar_v2.py --an3 reference/an3_reports.csv --blocks reference/block_log.csv --as-default
python src/08b_ml_eval.py --mode onset --folds 4 --test-days 30                   # ~8 dk (16 çekirdek)
python src/08b_ml_eval.py --mode onset --calm-days 7 --folds 4 --test-days 30
python src/08b_ml_eval.py --mode all --folds 4 --test-days 30
python src/13_escalation.py                                                       # ~5 dk
python src/07b_graph_v2.py
```

D0 karşılaştırması için `parquet/conflict_page_days_d0` geçici olarak `conflict_page_days` yerine konup 08b `RESULTS_DIR=runs/1y/results_d0` ile çalıştırıldı.

---

## Ölçeklenebilirlik: tek makine, GCP Dataproc, formatlar, akış (1 yıl)

Ham sayılar `reports/1year/` altında:
- `benchmarks_local.csv`, `benchmarks_dataproc.csv`, `stream_latency.csv`
- grafikler `fig_scaling.png` ve `fig_stream_latency.png` (`make_figures.py` ile üretiliyor)

Ortamlar:
- **Tek makine:** WSL2, 16 mantıksal çekirdek, 48 GB.
- **Küme:** GCP Dataproc 2.2 (Spark 3.5, YARN), `europe-west1`. Master `n2-highmem-2`, 2 worker `n2-standard-4` (pd-balanced 100 GB). Toplam 10 vCPU; deneme hesabının 12 vCPU kotasının içinde. Veri Cloud Storage'da.
- **Ölçüm düzeni:** executor başına 2 çekirdek, 5 GB. Tekrar sayısı tablolarda yazıyor.

### 1 yıllık pipeline'ın tamamı bulutta (`scripts/dataproc_pipeline.sh`, 4 executor)

Parquet → revert'ler → D0 → v2 → AN3 ve engel doğrulaması → üç tahmin görevi → tırmanma, toplam **91,5 dakika**. Bütün sayılar tek makinedekilerle birebir aynı:
- 42.741.130 revizyon, 2.098.982 revert;
- D0: 48.974 sayfa-gün;
- v2: 9.607 kavga, 11.810 sayfa-gün;
- AN3 recall 0,631, engel recall 0,730;
- LR AP'leri aynı.

Random forest ve GBT AP'leri ±0,001–0,005 farklı. Ağaçların rastgeleliği veri bölünmesine bağlı olduğu için bu normal; hepsi güven aralıkları içinde.

| Adım (bulut, 4 executor) | Süre |
|---|---|
| TSV.bz2 → Parquet (+ bucketed tablo) | 540 sn (+115 sn) |
| Revert self-join | 52 sn |
| `01b` revert meta | 453 sn |
| `04b` v2 (bench) | 131 sn |
| `08b` her tahmin görevi | 950–1.150 sn |
| `13` tırmanma | 333 sn |

### Executor ölçeklemesi (Dataproc)

Self-join'lerde 3 tekrar, ortalama ± std. Parquet 1 tekrar.

| Executor (çekirdek) | TSV→Parquet | Revert join | Revert join, bucketed (shuffle yok) | Bucketed kazancı |
|---|---|---|---|---|
| 1 (2) | 1.248 sn | 97,0 ± 2,9 sn | 58,1 ± 3,4 sn | %40 |
| 2 (4) | 746 sn (1,67×) | 61,9 ± 2,1 sn (1,57×) | **38,0 ± 0,4 sn** (1,53×) | %39 |
| 4 (8) | 540 sn (**2,31×**) | 51,9 ± 0,5 sn (**1,87×**) | 43,2 ± 0,3 sn (1,34×) | %17 |

- **Bucketing veri büyüdükçe daha çok kazandırıyor.** 3 ayda join'i %10–17 hızlandırıyordu, 1 yılda %17–40.
- **Bucketed join 4 executor'da 2'den yavaş.** 32 bucket'ın bazıları çok büyük (çok düzenlenen sayfalar aynı bucket'a düşüyor). Bu veri çarpıklığı (skew) olduğu için işçi eklemek en büyük görevi kısaltmıyor. Bucket sayısını artırmak (64–128) denenmedi.

### Cloud Storage ile HDFS (4 executor, aynı revert join, 3 tekrar)

| Okunan yer | Süre |
|---|---|
| Cloud Storage (`gs://`) | 52,0 ± 3,1 sn |
| HDFS (`hdfs://`, `distcp` ile kopyalanmış) | 42,1 ± 2,5 sn (%19 daha hızlı) |

Fark, verinin ağ üzerinden nesne deposundan okunmasının maliyeti. HDFS kümeyle birlikte silindiği için kalıcı veri Cloud Storage'da tutuldu.

### Tek makinede çekirdek ölçeklemesi (Spark `local[n]`, `scripts/local_extras.sh`)

| Çekirdek | Revert join, 1 yıl (3 tekrar) | Hızlanma | TSV→Parquet, 3 ay (1 tekrar) | Hızlanma |
|---|---|---|---|---|
| 1 | 57,6 ± 0,8 sn | 1,0× | 324 sn | 1,0× |
| 2 | 30,2 ± 0,1 sn | 1,9× | 178 sn | 1,8× |
| 4 | 17,7 ± 0,3 sn | 3,2× | 105 sn | 3,1× |
| 8 | 13,4 ± 0,4 sn | 4,3× | 70 sn | 4,7× |
| 16 | 12,6 ± 0,3 sn | 4,6× | 59 sn | 5,5× |

- **4 çekirdeğe kadar neredeyse ideal**, sonra bellek ve disk bant genişliği sınırlıyor. 16 mantıksal çekirdeğin bir kısmı hyper-thread.
- **Mutlak süreler tek makinede kümeden kısa.** 8 çekirdekte join 13 sn, kümede 8 çekirdekte 52 sn. Tek makine yerel SSD'den okuyor; küme ağ üzerinden Cloud Storage'dan okuyor ve shuffle verisini ağda taşıyor. Bulut vCPU'su da bir hyper-thread.
- **Bu boyutta (1 yıl) iyi bir tek makine yeterli.** Kümenin değeri, makine ekledikçe süreyi düşürmesi ve tek makinenin belleğini aşan veride ortaya çıkıyor. Pandas belleği 3 ayda 3,8 GB, 1 yılda 13,7 GB; doğrusal giderse ~3,5 yılda 48 GB'ı aşar. Bu nokta henüz ölçülmedi.

### TSV.bz2 ile Parquet (`14_format_bench.py`, 1 yıl, 16 çekirdek, 3 tekrar)

**Sorgu:** makale revizyonlarının aylık sayısı ve geri alınanlar. İki formatın sonucu birebir aynı.

| Format | Disk | Sorgu |
|---|---|---|
| Ham dump, TSV.bz2 (bütün olaylar, 78 metin sütunu) | 6,82 GB | 191,3 ± 3,5 sn |
| Parquet (makale revizyonları, 28 tipli sütun, `ym` bölümlü) | 3,38 GB | 0,3 sn (ilk okuma 1,1 sn) |

Fark ~600 kat. Bunun bir kısmı Parquet'in sütun bazlı ve sıkıştırılmış olmasından, bir kısmı da dönüşüm sırasında makale dışı olayların bir kez elenmiş olmasından geliyor. TSV'yi her sorguda yeniden açıp ayrıştırmak gerekiyor.

### Kafka gecikmesi (`scripts/stream_v2_demo.sh`, 3 partition, tek broker)

| Gönderim hızı | Olay | WAR gecikmesi p50 / p95 | ESC gecikmesi p50 / p95 | İşleme kapasitesi |
|---|---|---|---|---|
| 100/sn | 11.746 (1–3 Kasım) | 0,6 / 1,9 sn | 1,6 / 2,4 sn | 449/sn |
| 1.000/sn | 111.920 (Kasım) | 1,2 / 2,0 sn | 1,5 / 2,4 sn | 4.135/sn |
| 10.000/sn | 480.075 (Ağu–Kas) | 1,4 / 2,3 sn | 2,4 / 3,3 sn | 18.921/sn |

- **Gecikme hızla neredeyse değişmiyor.** Çoğu 2 saniyelik mikro-batch tetiğinden geliyor. ESC'deki ek süre, her batch'te GBT modelinin çalışması.
- **"İşleme kapasitesi"** sadece batch işleme süresine bölünmüş olay sayısı. Düşük hızda batch'ler küçük olduğu için sabit maliyet baskın, kapasite düşük görünüyor; 10.000/sn'de gelen yükün ~1,9 katı.
- **İngilizce Wikipedia'nın gerçek revert hızı saniyede birkaç olay**, sistem bunun binlerce katını gecikme artmadan karşılıyor.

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
