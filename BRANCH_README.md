# `yusuf/ml-graphframes-bucketing` Branch Özeti ve Gerçek Veri Sonuçları

> **Not (Takım Arkadaşlarına):** Bu branch, Doğa'nın `main` branch'indeki çalışan 1 aylık hattı **hiç bozmadan** üzerine proposal + literatür (VEWS, DePP, Chhabra 2020, ORES, Träris & Balsacq 2021) ve hocanın geri bildirimleri doğrultusunda kalan teknik parçaları ekler. Tüm mevcut komutlar ve `run_all_synthetic.sh` geriye dönük tam uyumludur.

---

## 1. Bu Branch'te Neler Değişti?

| Dosya | Yapılan Değişiklik | Neden Gerekliydi? |
| :--- | :--- | :--- |
| `src/common.py` | `is_bot_expr()` gerçek MediaWiki TSV (`NULL`/`""`, `"name,group"`) + `event_user_is_bot_by_historical` + sentetik (`"array()"`) uyumlu hale getirildi; `get_spark()` içine `enable_hive`, `disable_broadcast`, `spark.sql.requireAllClusterKeysForCoPartition=false` ve Spark 3.5.3 GraphFrames JAR koordinatı eklendi. | Eski `is_bot_expr()` yalnızca `event_user_is_bot_by` kontrol ediyordu; Spark 3.5'in default `requireAllClusterKeysForCoPartition=true` ayarı `page_id` bucketing'e rağmen 2-sütunlu self-join'de 2 shuffle üretiyordu. |
| `src/01_to_parquet.py` | `KEEP` listesine `page_title`, `page_seconds_since_previous_revision`, `event_user_blocks_historical`, `event_user_is_bot_by_historical` ve `event_user_revision_count` eklendi. Normal `ym`-partitioned Parquet'e ek olarak `BUCKETS` (varsayılan `32`) ile `revisions_bucketed` (`bucketBy("page_id").sortBy("page_id", "revision_id")`) tablosu üretiliyor. | Proposal'daki `page_id` bucketing, makale başlıklarıyla dışsal doğrulama ve DePP makalesinin en güçlü ML sinyalleri için gerekliydi. |
| `src/03_reverts.py` | `--bucketed` modu eklendi; fiziksel plandaki `Exchange` (shuffle) sayısını otomatik okuyup ekrana ve `results/benchmarks.csv` dosyasına yazıyor; `page_title` sütununu `reverts` tablosuna taşıyor. | `plain-parquet` (`exchanges=2`) vs `bucketed` (`exchanges=0`) sıfır-shuffle co-located self-join kanıtı. |
| `src/04_editwar.py` | Batch 3RR hesabı takvim gününden gerçek **24 saatlik kayan pencereye** (`rangeBetween(-86400, 0)`) geçirildi; M-statistic tablosuna `page_title` eklendi; `reference/controversial_issues.txt` (1.483 madde) ile otomatik `Precision@20/50/100/200` doğrulaması eklendi (`results/controversial_validation.csv`). | Gece yarısını aşan 3RR ihlallerini kaçırmamak ve proposal'daki `List_of_controversial_issues` doğrulamasını otomatikleştirmek için. |
| `src/07_graph.py` | Zamansal sızıntıyı önlemek için `--end-date YYYY-MM-DD` eklendi. `GraphFrames` motorunda Spark 3.5 OOM plan şişmesini önlemek için `connectedComponents(algorithm="graphx")` + `/tmp/graphframes-ckpt` kullanıldı; `in_degree` ve `out_degree` eklendi. Rapor için hash'li `node_metrics` korunurken ML join'i için `node_features_ml` çıktısı eklendi. | Proposal'daki gerçek dağıtık **GraphFrames** çalıştırması + ML test dönemine veri sızıntısını sıfırlamak için. |
| `src/08_ml.py` | **DePP özellikleri** (`log_avg_sec_between_revs`, `log_min_sec_between_revs`, `log_avg_abs_bytes_diff`, `blocked_share`, `log_avg_editor_exp`), oran/büyüme özellikleri ve **GraphFrames düğüm özellikleri** (`max_pagerank`, `avg_pagerank`, `n_graph_editors`, `n_communities`, `max_out_degree`) bağlandı. `train.cache()` ve `F.broadcast(gf)` ile 10x+ hızlandırıldı. Spark 3.5 `BinaryClassificationEvaluator` `VectorUDT` uyumluluğu düzeltildi. | 1 aylık veride basit baseline'ları geçmek, literatür sinyallerini modele katmak ve eğitim süresini 10+ dakikadan ~2 dakikaya indirmek için. |
| `src/09_pandas_baseline.py` | Anonim kullanıcılar (`ukey`) Spark `03_reverts.py` ile birebir aynı şekilde dahil edildi; `peak_rss_mb` bellek ölçümü ve `--from-raw` (ham `.tsv.bz2` okuma) modu eklendi. | Spark ile birebir aynı revert sayısını (187.529) üreten adil karşılaştırma ve RAM tüketimi kanıtı için. |
| `reference/controversial_issues.txt` | Wikipedia `Wikipedia:List_of_controversial_issues` sayfasından MediaWiki API ile çekilen **1.483** güncel referans makale başlığı eklendi. | `04_editwar.py` dışsal doğrulaması her makinede çevrimdışı çalışabilsin diye. |

---

## 2. Gerçek Veri Deney Sonuçları (`enwiki 2026-01`, 1 Ay)

- **Veri Seti:** `2026-10.enwiki.2026-01.tsv.bz2` (**555 MiB / 581.6 MB** sıkıştırılmış)
- **Ortam:** Docker Compose (`apache/spark:3.5.3-python3`, Java 11, `DRIVER_MEM=1400m`, 2 vCPU worker limitli + `apache/kafka:3.8.0` KRaft tek broker, HP Victus 8 GB RAM host / 4 GB WSL2)

### 2.1 Depolama, Co-located Self-Join & Çekirdek Ölçekleme (`results/benchmarks.csv`)

| Adım / Mod | Süre (sn) | Çıktı / Mühendislik Kanıtı |
| :--- | :---: | :--- |
| `01_to_parquet` (`.tsv.bz2` → Parquet) | `178.02s` | `555 MB` `.bz2` → **`264 MB`** Parquet (`3.472.378` ana-madde revizyonu, `ns=0`) |
| `01_to_parquet` (`bucketBy("page_id")`, 32) | `111.89s` | `270 MB` bucketed + sorted tablo (`revisions_bucketed`) |
| **Pandas** (`09_pandas_baseline`, Parquet) | `8.80s` | **`187.529` revert** (Spark ile birebir aynı!) \| **`peak_rss = 1.261 MB`** |
| **Spark `local[1]`** (`plain-parquet`) | `24.62s` | `187.529` revert \| `SortMergeJoin`, `exchanges=2` ($T_1$ taban) |
| **Spark `local[2]`** (`plain-parquet`) | `14.17s` | `187.529` revert \| **`T₁/T₂ = 1.74x` hızlanma** |
| **Spark `local[4]`** (`plain-parquet`) | `14.91s` | `187.529` revert \| 2 vCPU container sınırında doygunluk (`1.65x`) |
| **Spark `bucketed`** (co-located) | `32.33s` | `187.529` revert \| **`exchanges=0` (sıfır shuffle doğrulandı!)** |

> **Önemli Notlar (Rapora Girecek Bulgular):**
> 1. **Bellek duvarı kanıtı:** Sadece 1 aylık 264 MB Parquet üzerinde bile Pandas `1.26 GB` RAM tüketti; 3–6 aylık veri ve ham TSV okumada standart tek makine belleğini aşacaktır.
> 2. **Sıfır-shuffle bulgusu:** Varsayılan `spark.sql.requireAllClusterKeysForCoPartition=true` ayarı 2 sütunlu `(page_id, revision_id)` self-join'de `page_id` bucketing'e rağmen 2 shuffle üretiyordu; `false` yapılarak `exchanges: 2 → 0` fiziksel planda kanıtlandı. (Tek düğümde lokal bellek shuffle'ı ucuz olduğu için `bucketed` okuma maliyeti 1 ayda daha yüksek çıktı; asıl süre kazancı multi-node ağ shuffle'ında beklenmektedir.)

### 2.2 Edit War Etiketleme & Dışsal Doğrulama (`04_editwar.py`)

- **Conflict page-days:** **`4.207`** (`3.705` farklı makale)
- **24 saatlik kayan pencere 3RR ihlali:** **`6.402`** (sayfa-gün-kullanıcı)
- **M-statistic En Yüksek 10 Makale (Ocak 2026):**
  1. `Nicolás_Maduro` (`M=616`, 7 çift, 11 editör)
  2. `Deaths_in_2026` (`M=610`, 6 çift, 10 editör)
  3. `2020s_Minnesota_fraud_scandals` (`M=585`, 8 çift, 9 editör)
  4. `President_of_Venezuela` (`M=204`, 7 çift, 12 editör)
  5. `My_Little_Pony:_The_Movie_(2017_film)` (`M=171`, 6 çift, 9 editör)
  6. `Ikkis` (`M=156`, 3 çift, 4 editör)
  7. `2025–26_Super_League_(Indonesia)` (`M=147`, 4 çift, 7 editör)
  8. `Opinion_polling_for_the_next_Polish_parliamentary_election` (`M=144`, 4 çift, 6 editör)
  9. `The_SpongeBob_SquarePants_Movie` (`M=132`, 5 çift, 6 editör)
  10. `Albanian–Yugoslav_border_war_(1921)` (`M=130`, 7 çift, 10 editör)
- **`List_of_controversial_issues` Doğrulaması (`results/controversial_validation.csv`):**
  - `Precision@20 = 0.0000`, `Precision@50 = 0.0000`, `Precision@100 = 0.0100 (1/100)`, `Precision@200 = 0.0050 (1/200)`.
  - **Bilimsel Bulgu:** Ocak 2026'da patlayan en şiddetli edit war'ların %99'u statik eski tartışmalı konular listesinde yer almayan **güncel haber/olay maddelerinde** (`Nicolás_Maduro`, `2026_United_States_intervention_in_Venezuela`, `2020s_Minnesota_fraud_scandals`) yaşanmaktadır. Bu bulgu, yalnızca önceden bilinen 1.208 sayfayı inceleyen Chhabra et al. (2020) yaklaşımının neden yetersiz kaldığını ve tüm `enwiki` dump'ını tarayan dağıtık mimarimizin değerini ampirik olarak doğrulamaktadır.

### 2.3 GraphFrames Çatışma & İttifak Grafı (`07_graph.py --engine graphframes --end-date 2026-01-21`)

- **Süre:** `91.22 sn` (zamansal sızıntı sıfır — sadece ML kesim tarihinden önceki olaylar)
- **Çatışma kenarları:** `64.324` | **İttifak kenarları:** `2.243`
- **En merkezi editör:** PageRank = **`37.89`** (`in_degree=75`, `out_degree=1028`)
- **En büyük 5 ittifak topluluğu (Label Propagation):** `289`, `37`, `23`, `23`, `20` editör

### 2.4 MLlib 24 Saatlik Tahmin Sonuçları (`08_ml.py`, Kesim: `2026-01-22`)

#### Mod 1: `mode=all` (Eğitim: `35.042` / `311` pozitif | Test: `39.051` / `293` pozitif | Taban oran: `0.0075`)
| Model | PR-AUC | P@50 | R@50 | Lift@50 | P@200 | R@200 | Lift@200 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Random Forest (GraphFrames + DePP)** | **0.0414** | **0.140** | **0.0239** | **18.66x** | **0.145** | **0.0990** | **19.33x** |
| Logistic Regression (GraphFrames + DePP) | 0.0333 | 0.040 | 0.0068 | 5.33x | 0.065 | 0.0444 | 8.66x |
| `baseline_persist (conflict_today)` | 0.0376 | 0.040 | 0.0068 | 5.33x | 0.050 | 0.0341 | 6.66x |
| `baseline_reverts3_score` | 0.0264 | 0.080 | 0.0137 | 10.66x | 0.045 | 0.0307 | 6.00x |
| `baseline_rule (>3 reverts in 3d)` | 0.0238 | 0.040 | 0.0068 | 5.33x | 0.015 | 0.0102 | 2.00x |
| Random (taban oran) | 0.0075 | — | — | 1.00x | — | — | 1.00x |

- **RF En Önemli Özellikler (`mode=all`):** `max_pagerank (0.086)`, `n_communities (0.085)`, `avg_pagerank (0.066)`, `reverts_7 (0.064)`, `log_avg_editor_exp (0.063)`, `reverts_3 (0.063)`, `log_min_sec_between_revs (0.060)`, `max_out_degree (0.052)`.
- **Kazanım:** Önceki 1 aylık sürümde modeller `baseline_persist`'i geçemiyordu; **GraphFrames + DePP** özellikleriyle Random Forest hem **PR-AUC'de tüm baseline'ları geçti** hem de `P@50` ve `P@200`'de `baseline_persist`'in **3 katı** isabet (`19.33x` Lift) yakaladı.

#### Mod 2: `mode=onset` — Son 14 Gündür Sakin Sayfalar (Eğitim: `32.249` / `212` pozitif | Test: `36.203` / `187` pozitif | Taban oran: `0.0052`)
| Model | PR-AUC | P@50 | Lift@50 | P@200 | Lift@200 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Logistic Regression (GraphFrames + DePP) | 0.0117 | 0.000 | 0.00x | 0.025 | 4.84x |
| Random Forest (DePP, `--no-graph` ablation) | 0.0083 | **0.040** | **7.74x** | 0.015 | 2.90x |
| Logistic Regression (DePP, `--no-graph`) | 0.0112 | 0.020 | 3.87x | **0.030** | **5.81x** |
| `baseline_reverts3_score` | 0.0120 | 0.000 | 0.00x | 0.030 | 5.81x |
| `baseline_rule (>3 reverts in 3d)` | 0.0119 | 0.020 | 3.87x | 0.015 | 2.90x |

- **Neden 3–6 ay gerekli?** 1 aylık veride 14 günlük sakinlik penceresi (warmup) düşülünce `onset` eğitimi için yalnızca **7 gün (`212` pozitif)** kalıyor. Buna rağmen DePP özellikli RF en riskli 50 sakin sayfada kural baseline'ının **2 katı** (`Lift@50 = 7.74x`) yakaladı ve en önemli 4 özelliğin tamamı DePP sinyalleri çıktı (`log_min_sec_between_revs`, `log_avg_editor_exp`, `log_avg_sec_between_revs`, `log_avg_abs_bytes_diff`). Final aşamasında 3–6 aya çıkıldığında eğitim penceresi 10+ kat büyüyecektir.

### 2.5 Kafka Replay + Spark Structured Streaming (`30.000` Gerçek Revert @ `1.000 ev/sn`)

| Alarm Tipi | Üretilen Pencere Alarmı | Tekil Makale | Ortalama Gecikme | Max Gecikme | İşleme Hızı |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **3RR** (>3 revert / 24s) | `1.954` | `79` | **`2.65 sn`** | `4.05 sn` | `126.2 satır/sn` |
| **WAR** (karşılıklı / 24s) | `18.741` | `782` | `17.65 sn` | `30.51 sn` | **`585.4 satır/sn`** |

---

## 3. Bu Branch'i Kendi Bilgisayarınızda Nasıl Çalıştırırsınız?

```bash
git checkout yusuf/ml-graphframes-bucketing
export PYTHONPATH=src CORES=2 DRIVER_MEM=1400m SHUFFLE_PARTS=32 BUCKETS=32 SIZE_LABEL=1month_enwiki

# 1. Parquet + page_id bucketing
python src/01_to_parquet.py

# 2. Revert self-join (normal ve co-located 0-shuffle)
python src/03_reverts.py
python src/03_reverts.py --bucketed

# 3. Edit war, 24s kayan pencere 3RR, M-statistic ve List_of_controversial_issues Precision@k
python src/04_editwar.py

# 4. Zamansal sızıntısız GraphFrames (kesim tarihinden önceki olaylar)
spark-submit --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 \
  src/07_graph.py --engine graphframes --end-date 2026-01-21

# 5. DePP + GraphFrames MLlib tahmin modelleri
python src/08_ml.py --mode all --k 50 200
python src/08_ml.py --mode onset --k 50 200

# 6. Adil Pandas baseline + çekirdek ölçekleme
python src/09_pandas_baseline.py
```

---

## 4. Progress Report Sonrası (Final Aşaması) Kalan İşler

1. **3–6 Aylık `enwiki` Ölçekleme (`2026-01` .. `2026-06`):** `onset` ML eğitim penceresini 7 günden 3–4 aya çıkarmak ve Pandas'ın bellek (OOM) sınırını deneysel olarak kaydetmek.
2. **Gerçek Multi-Node Cluster (AWS EC2 + S3, \$100 kredi ile):** 1 Master + 2 Worker Ubuntu EC2 (Spark Standalone) üzerinde çok düğümlü `T₁/Tₙ` hızlanma ve ağ üzerinden `plain-parquet` vs `bucketed (exchanges=0)` karşılaştırması.
3. **Streaming Yük Testi:** `100`, `1.000`, `10.000 ev/sn` hızlarında throughput/latency eğrisi.
