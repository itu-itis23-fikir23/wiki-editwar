# YZV411E Final Sunumu — Slayt Planı ve Konuşma Akışı

**Hedef süre:** 12–14 dakika sunum + 3–5 dakika soru-cevap (**13 slayt**, slayt başına ~1 dakika).
**Önerilen 3 kişilik paylaşım:**
- **Bölüm 1 (Slayt 1–4, ~3,5 dk — Doğa):** Problem, literatür farkımız, sistem mimarisi, veri hacmi (`3 ay → 1 yıl → 5 yıl`).
- **Bölüm 2 (Slayt 5–8, ~4,5 dk — Defne):** Kavga tanımı `v2` & gerçek doğrulama (AN3 + block log), sızıntı düzeltmesi, ML Soru 1 & Soru 2, Çatışma Grafı `v2`.
- **Bölüm 3 (Slayt 9–13, ~4,5 dk — Yusuf):** Gerçek zamanlı Kafka akışı (`ESC` + `WAR`), Büyük Veri ölçekleme (TSV vs Parquet, Pandas 64 GB OOM vs Spark, GCP Dataproc 1y & 5y, Bucketing, GCS vs HDFS), sonuç ve katkılar.

> **Not:** Slaytlara uzun paragraf koymayın: her slaytta **1 büyük rakam veya 1 grafik/tablo + en fazla 3–4 kısa madde** olsun. Ayrıntıları konuşmacı notundan anlatın.

---

## Slayt Slayt Plan

### Slayt 1 — Kapak (`0:30`)
- **Başlık:** *Detecting and Forecasting Edit Wars on Wikipedia with Spark and Kafka*
- **Alt başlık:** YZV411E Big Data Analytics — Final Project Presentation
- **Ekip:** Doğa Fikir (150230715), Yusuf Solmaz (150220306), Defne Yıldırım (150230727) — İTÜ
- **Konuşma notu:** Tek cümlelik kanca: *"Wikipedia'da her ay milyonlarca düzenleme yapılıyor; biz 5 yıllık 210 milyon revizyon üzerinde edit war'ları tespit eden, tırmanmadan önce tahmin eden ve saniyeler içinde Kafka üzerinden alarm üreten uçtan uca bir Büyük Veri sistemi kurduk."*

---

### Slayt 2 — Problem & Literatürden Farkımız (`1:00`)
- **Ana mesaj:** Önceki çalışmalar ya çevrimdışı/küçük ölçekli, ya sadece vandalizm/koruma odaklı, ya da tahmin ve erken uyarı içermiyor.
- **Slayt içeriği (küçük 4 satırlık karşılaştırma tablosu):**
  - *Sumi (2011) / Yasseri (2012):* Çevrimdışı M-istatistiği, dağıtık/akış mimarisi yok.
  - *Chhabra (2020):* 1.208 bilindik tartışmalı sayfada savaş *başladıktan sonra* SVC/SVR ile sonuç/uzunluk tahmini.
  - *ORES (2020) / VEWS (2015) / DePP (2019):* Tekil edit kalitesi, vandal kullanıcı veya sayfa koruması — çok editörlü edit war başlangıcı değil.
  - *Träris & Balsacq (2021):* Kafka–ClickHouse ile betimsel analitik; revert self-join, durumlu uyarı ve ML tahmin yok.
  - **Bizim sistemimiz:** Tüm `enwiki` (5 yıl, 210 M revizyon) + dağıtık Spark + gerçek cevap anahtarlarıyla doğrulanmış `v2` tanımı + tırmanma tahmini + gerçek zamanlı Kafka `ESC`/`WAR` alarmları.

---

### Slayt 3 — Uçtan Uca Sistem Mimarisi (`1:00`)
- **Ana mesaj:** Batch (Spark + MLlib + Graph) ve Streaming (Kafka + Structured Streaming) aynı `v2` mantığında birleşiyor.
- **Görsel (diyagram olarak slayta eklenecek):**

```mermaid
flowchart LR
    A["MediaWiki History<br/>TSV.bz2 (34.2 GB, 5y)"] --> B["Spark ETL<br/>Partitioned + 32-Bucket Parquet<br/>(17.1 GB, 210.4M rev)"]
    B --> C["Revert Self-Join<br/>0-Shuffle Bucketed<br/>(13.5M revert)"]
    C --> D["Edit War v2<br/>Vandal Filtre + 24s Zincir + k>=2<br/>(AN3 & Block Log Doğrulama)"]
    D --> E["MLlib Tahmin<br/>Soru 1: Yarın Kavga (RF)<br/>Soru 2: Tırmanma (GBT)"]
    D --> F["Çatışma Grafı v2<br/>22.7K Kullanıcı"]
    C --> G["Kafka Replay<br/>(100 - 10K olay/sn)"]
    E -.->|"Kayıtlı GBT Modeli"| H["Structured Streaming v2<br/>ESC Erken Uyarı + WAR İlan<br/>(1.4 - 2.4 sn gecikme)"]
    G --> H
```

- **Konuşma notu:** Tek tek 2 katmanı (Batch + Streaming) gösterip eğitilen GBT tırmanma modelinin doğrudan Kafka akışında canlı skor ürettiğini vurgulayın.

---

### Slayt 4 — Veri Seti ve Büyüme Ölçeği (`0:45`)
- **Ana mesaj:** Küçük 3 aylık prototipten 5 yıllık gerçek Büyük Veri ölçeğine (`210 M` satır) çıktık.
- **Slayt içeriği (temiz 3 satırlık tablo):**

| Seviye | Dönem (`2026-11` snapshot) | Ham `.bz2` | Makale Revizyonu | Parquet | Revert |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **3 ay** | `2026-01..03` | 1,71 GB | 10,48 M | 0,8 GB | 0,56 M |
| **1 yıl** | `2025-12..2026-11` | 6,82 GB | 42,74 M | 3,3 GB | ~2,2 M |
| **5 yıl** | `2021-12..2026-11` | **34,2 GB** | **210,42 M** | **17,08 GB** | **13,50 M** |

- **Alt not:** Ham dosya bütünlüğü (`bzip2 -t`), sütun budama (`78 → 27` sütun), `page_id` 32-bucket stratejisi.

---

### Slayt 5 — Neden Eski Tanım Yetmedi? Kavga Tanımı `v2` (`1:15`)
- **Ana mesaj:** Basit "aynı gün 1-1 karşılıklı revert (`D0`)" çoğunlukla vandalizm temizliği ve tek seferlik anlaşmazlık yakalıyordu.
- **Slayt içeriği (Sol: Sorun, Sağ: `v2` Çözümü):**
  - **Eski tanım (`D0`, 1 yıl = `48.974` sayfa-gün):**
    - Bot dışı revertlerin `%20,8`'i açıkça vandalizm/spam temizliği.
    - Karşılıklı olayların `%89`'u sadece 1-1'de bitiyor.
    - Gece yarısı (takvim günü) kavgayı ikiye bölüyor; çok kişili kavgalar zayıf görünüyor.
  - **Yeni tanım (`v2`, 1 yıl = `9.607` epizot, `8.310` sayfa):**
    1. **Özet & devriye aracı filtresi:** `vandal/spam/sock` + Huggle/AntiVandal/WikiShield çıkarıldı *(geçici hesaplar atılmadı — AN3'ün %32'si geçici hesap!)*.
    2. **24 saatlik zincir (epizot):** Takvim günü sınırı kalktı.
    3. **Sayfa düzeyinde k >= 2 tur:** En az bir kullanıcı >= 2 kez geri alıp >= 2 kez geri alınmış olmalı.

---

### Slayt 6 — İki Gerçek Cevap Anahtarıyla Doğrulama (`1:00`)
- **Ana mesaj:** Tanımı varsayımla değil, Wikipedia yöneticilerinin karara bağladığı gerçek vakalarla doğruladık.
- **Slayt içeriği:**
  - **Cevap Anahtarı 1:** `845` **WP:AN3** edit-warring şikâyeti (`814` eşleşen).
  - **Cevap Anahtarı 2:** `155.329` Wikipedia **block log** kaydı içinden **`1.919` "edit warring / 3RR" engeli**.

| Tanım (1 yıl) | Kavga Sayısı | AN3 Recall | Edit-War Engel Recall | Teyit Oranı (Alt Sınır) |
| :--- | :---: | :---: | :---: | :---: |
| **D0 (eski)** | 48.974 sayfa-gün | 0,768 | 0,909 | %3,6 |
| **v2 (yeni)** | **9.607 epizot** | **0,606** | **0,732** | **%10,4 (~3× artış)** |

- **Alt vurgu:** Rastgele 26 `v2` örneğinde elle doğrulama: **20/26 (~%75–85 gerçek içerik kavgası)**. Bilinen sınır: sadece identity revert görüldüğü için AN3 tavanı `%82,2`.

---

### Slayt 7 — Tahmin Modelleri: Soru 1 & Soru 2 + Sızıntı Düzeltmesi (`1:30`)
- **Ana mesaj:** Gelecek sızıntısını yakalayıp temizledik; hem ertesi gün önceliklendirme (14–38×) hem ilk 1-1 anında tırmanma erken uyarısı (`AP 0,264`) çalışıyor.
- **Slayt içeriği (1 yıllık veri, son 4 ay rolling-origin, %95 sayfa-bootstrap GA):**
  - **Kritik mühendislik yakalaması (Data Leakage):** Epizotun ilk revert gününü etiketlemek geleceği sızdırıp RF'yi yapay `AP 0,61` yapmıştı → etiket **savaş ilan anına (`esc_ts`, 2. tur)** çekildi.
  - **Soru 1 (`08b` — Yarın kavga olacak mı?):**
    - Yeni kavga (`onset`, 14 gün sakin, taban `%0,24`): RF+user **AP `0,034`** → **rastgeleye göre 14×**, basit kuralın ~3×'i (`D0`'da sadece `3,3×`).
    - Devam/tümü (`all`, taban `%0,37`): RF+user **AP `0,140`** → **38×** (ilk 200 tahminde ~94 doğru).
  - **Soru 2 (`13` — İlk 1-1 karşılıklı revert 24 saatte edit war'a dönüşür mü?):**
    - Test: `20.488` tetik (`%13,6` tırmanıyor) → **GBT AP `0,264`**, **ROC-AUC `0,69`**, en riskli `%5`'te **%35,4 precision** (basit kurallar `0,15–0,17`).
    - **#1 sinyal:** Karşı tarafın ne kadar hızlı geri koyduğu (`log_secs_to_revert`).
- **Görsel:** *(Üretilecek yeni 1 yıllık ML bar/dot-plot grafiği: Soru 1 & Soru 2 yan yana).*

---

### Slayt 8 — Çatışma Grafı `v2` Bulguları (`0:45`)
- **Ana mesaj:** Tüm revertlerden kurulan ilk grafta merkezde vandalizm devriyeleri çıkıyordu; `v2` epizotlarına indirgeyince gerçek edit-war yapısı ortaya çıktı.
- **Slayt içeriği (4 vurucu sayı kartı):**
  - **22.756** kullanıcı en az 1 edit war'a karışmış.
  - Kavga başına medyan **4 katılımcı** ve **6 revert** *(tipik edit war 2 kişilik değil!)*.
  - Kullanıcıların sadece **%10,7'si** (>= 3 kavga), tüm kavgaların **%95,2'sinde** yer alıyor (yoğunlaşmış çekirdek grup).
  - En büyük ittifak topluluğu: **232 kullanıcı** (aynı kavgada aynı kişiyi geri alanlar).

---

### Slayt 9 — Gerçek Zamanlı Kafka Akışı `v2`: Canlı `ESC` + `WAR` (`1:00`)
- **Ana mesaj:** Eğitilen GBT modeli doğrudan Spark Structured Streaming'e bağlandı; saniyede 10.000 olayda ~2 saniye gecikmeyle çevrimdışıyla birebir aynı alarmları üretiyor.
- **Görsel:** [reports/1year/fig_stream_latency.png](../reports/1year/fig_stream_latency.png)
- **Slayt içeriği (`100` → `1.000` → `10.000 olay/sn`, `480.075` olay):**
  - İşleme kapasitesi: **~18.921 olay/sn** (`10.000/sn` akışta kuyruk birikmiyor).
  - Gecikme (p50 / p95): **WAR `1,4 / 2,3 sn`**, **ESC (canlı GBT skoru dahil) `2,4 / 3,3 sn`**.
  - **Birebir tutarlılık:** Çevrimdışı `04b`/`13` ile tam aynı sayıda alarm (**`1.458 WAR`**, **`9.813 ESC`**).
  - Canlı akışta en yüksek riskli ilk 10 tetiğin **7'si** gerçekten edit war'a dönüştü (*Grok (chatbot)*, *Colorado*, *Hurricane Nate*...).

---

### Slayt 10 — Büyük Veri Ölçekleme I: Format & Pandas vs Spark Kırılma Noktası (`1:15`)
- **Ana mesaj:** 3 ayda Pandas hızlı, 1 yılda Spark 2× öne geçiyor, **5 yılda Pandas 64 GB RAM'de bile çöküyor — Spark 1,9 dakikada bitiriyor.**
- **Slayt içeriği (Net kırılma tablosu — revert self-join):**

| Veri Boyutu | Revizyon | Pandas (Parquet) | Spark (Tek Makine) | Kazanan |
| :--- | :---: | :---: | :---: | :--- |
| **3 ay** | 10,5 M | **4,6 sn** (`3,8 GB` RAM) | 5,7 sn (`16 çekirdek`) | Pandas |
| **1 yıl** | 42,7 M | 23,3 sn (`13,7 GB` RAM) | **12,6 sn** (`16 çekirdek`) | **Spark (1,85×)** |
| **5 yıl** | **210,4 M** | **OOM (`Killed`, 64 GB RAM!)** | **114,1 sn** (`8 vCPU, 24g`) | **Sadece Spark!** |

- **Ek 2 güçlü ölçüm:**
  - **TSV.bz2 vs Parquet (1 yıl):** `191,3 sn` → **`0,33 sn`** (**~600× hızlanma**).
  - **Tek makine çekirdek ölçekleme (`local[1→16]`):** 1y join `57,6 → 12,6 sn` (**4,6×**), 3m Parquet `324 → 59,5 sn` (**5,5×**).

---

### Slayt 11 — Büyük Veri Ölçekleme II: GCP Dataproc, Bucketing ve GCS vs HDFS (`1:15`)
- **Ana mesaj:** Gerçek çok düğümlü bulut kümesinde (`1→4 executor`) 2,3× hızlanma, 5 yılda %23,8 bucketing kazancı ve %19 GCS ağ maliyeti ölçüldü.
- **Görsel:** [reports/1year/fig_scaling.png](../reports/1year/fig_scaling.png) *(5 yıllık Dataproc barı eklenerek güncellenebilir)*
- **Slayt içeriği (GCP Dataproc `1 master n2-highmem-2 + 2 worker n2-standard-4`, 12 vCPU kota):**
  - **1 yıl tam pipeline (`01..13`):** Bulutta birebir aynı sonuçlarla **`91,5 dk`**.
  - **Yatay ölçekleme (`1→2→4 executor`):** `to_parquet` `1248 → 746 → 540 sn` (**2,31×**), `self-join` `97 → 62 → 52 sn` (**1,87×**).
  - **5 yıl stres testi (`210,4 M` rev., `13,5 M` revert, `4 exec`):** `to_parquet` `37,4 dk`, `plain join` `168,7 sn` → **`bucketed (0 shuffle)` `128,6 sn` (%23,8 hızlı!)** *(1 yılda %17 idi — veri büyüdükçe shuffle tasarrufu arttı)*.
  - **GCS (`gs://`) vs yerel `hdfs://` (4 exec, 3 tekrar):** `52,0 sn → 42,1 sn` (**HDFS %19 hızlı** — ağ maliyeti izole edildi).

---

### Slayt 12 — Öğrenilen Dersler & Bilinen Sınırlar (`0:45`)
- **Ana mesaj:** Dürüst sistem ve veri analizi — nerede çalıştı, nerede sınıra çarptı?
- **4 kısa madde:**
  1. **Etiket kalitesi modeli belirler:** `D0 → v2` geçişi aynı modelin lift'ini `3,3× → 14×` çıkardı; nedensel olmayan etiketleme (`0,61` AP) ciddi sızıntı tuzağıydı.
  2. **Identity revert tavanı:** Kısmi geri almalar MediaWiki identity bayrağında görünmüyor (AN3 tavanı `%82,2`).
  3. **Donanım & ağ dengesi:** 1 yılda 16 çekirdekli yerel NVMe, 8 vCPU'luk ücretsiz bulut kümesinden hızlı; kümenin asıl zorunluluğu 5 yılda Pandas'ın 64 GB'da çökmesi ve yatay büyüme kapasitesi.
  4. **Bucketing amortismanı:** 32-bucket yazma tek seferlik join'de ek maliyet, ama çoklu sorgu ve 5 yıllık büyük shuffle'da (`%23,8`) net kazanç.

---

### Slayt 13 — Özet & Teşekkür / Sorular (`0:30`)
- **4 özet rakam (büyük kartlar):**
  - **`210,4 M`** revizyon / **`13,5 M`** revert (5 yıl, GCP Dataproc)
  - **`3×`** daha temiz edit war tanımı (`v2`, AN3 & block log doğrulamalı)
  - **`14×–38×`** ertesi gün lift & **`%35,4`** top-%5 canlı erken uyarı kesinliği (`GBT`)
  - **`18,9K olay/sn`** Kafka akışı (`~2 sn` gecikme) & **64 GB Pandas OOM → Spark 114 sn**
- **GitHub linki + "Sorularınız?"**

---

## Hazırlanması Gereken Görseller (Eksik Liste)

| Görsel | Durum | Nerede Kullanılacak? |
| :--- | :---: | :--- |
| [reports/1year/fig_stream_latency.png](../reports/1year/fig_stream_latency.png) | Hazır | Slayt 9 |
| [reports/1year/fig_scaling.png](../reports/1year/fig_scaling.png) | Hazır *(5y eklenebilir)* | Slayt 11 |
| **Sistem Mimarisi Diyagramı** | Çizilecek *(yukarıdaki Mermaid şablonundan)* | Slayt 3 |
| **1 Yıllık ML Sonuç Grafiği (Soru 1 + Soru 2)** | Üretilecek *(Python script ile 5 dk)* | Slayt 7 |
| **Pandas vs Spark 3m→1y→5y OOM Kırılma Grafiği** | Üretilecek *(Python script ile 5 dk)* | Slayt 10 |

---

## Jüri / Hoca İçin En Zor 6 Soru ve Hazır Cevaplar (Q&A)

1. **"1 yılda tek makine (`12,6 sn`) neden GCP Dataproc'tan (`42–52 sn`) daha hızlı?"**
   - *Cevap:* Ücretsiz GCP kotası nedeniyle Dataproc'ta en fazla 8 worker vCPU (4 fiziksel çekirdek) açabildik; tek makinede ise 16 yerel çekirdek + NVMe SSD vardı. Ayrıca `gs://` vs `hdfs://` deneyimiz sürenin `%19`'unun Cloud Storage ağından geldiğini gösterdi. Kümenin kazancını hem kendi içinde `1→4 executor` (`2,3×`) ölçeklenmesinde hem de 5 yılda Pandas 64 GB'da OOM verirken Spark'ın işi bitirmesinde gösterdik.
2. **"Soru 1'de `onset` AP `0,034` çok düşük değil mi?"**
   - *Cevap:* `onset` olayının taban oranı sadece `%0,24` (530 bin adayda 1.276 pozitif). `0,034` rastgeleye göre **14×**, basit kurala göre **3×** daha iyi — bu bir önceliklendirme/sıralama aracı. Doğrudan alarm için **Soru 2'yi** ekledik: ilk 1-1 karşılıklı revert anında taban `%13,6`, GBT modelimiz **AP `0,264` / ROC-AUC `0,69`** ve en riskli `%5`'te **`%35,4` kesinlik** veriyor; Kafka'da da canlı bu modeli koşturuyoruz.
3. **"Modelde veri sızıntısı (data leakage) olmadığından nasıl eminsiniz?"**
   - *Cevap:* Üç önlem: (1) Tüm öznitelikler yalnızca t günü ve öncesinden hesaplanıyor, (2) son 4 ay her biri yalnızca kendi geçmişiyle eğitilen rolling-origin düzeninde test edildi, (3) `v2` epizotlarının ilk revert gününü etiketlemenin geleceği sızdırdığını fark edip (`AP 0,61` anomali) etiketi 2. turun tamamlandığı `esc_ts` anına çektik.
4. **"Neden geçici/anonim hesapları `v2` tanımından tamamen çıkarmadınız?"**
   - *Cevap:* Önce denedik; ama `WP:AN3` gerçek şikâyetlerinin **`%32`'sinin geçici hesap** olduğu çıktı ve bu filtre AN3 recall'unu `0,61`'den `0,38`'e çökertti. Bu yüzden hesap bilgisini etiket filtresi değil, ML tahmin özniteliği olarak kullandık; vandalizmi ise özet + devriye araçlarıyla (`%20,8`) eledik.
5. **"Bucketing neden 1 yılda %17, 5 yılda %23,8 kazandırdı?"**
   - *Cevap:* `page_id` bazlı 32 bucket self-join'de `2 shuffle exchange → 0`'a düşürüyor. Veri 1 yıldan 5 yıla (`42,7 M → 210,4 M`) çıkınca ağ/disk üzerinden taşınacak shuffle hacmi 5× büyüdü, bu yüzden shuffle'ı sıfırlamanın kazancı `%17`'den `%23,8`'e (`40 sn` net tasarruf) yükseldi.
6. **"Neden sadece `identity revert` kullandınız?"**
   - *Cevap:* MediaWiki History dökümünde revizyon metinleri değil SHA-1 tabanlı `identity revert` bayrağı bulunur. Bunun AN3 şikâyetlerinin `%82,2`'sini erişilebilir bıraktığını açıkça ölçüp üst sınır (ceiling) olarak raporladık.
