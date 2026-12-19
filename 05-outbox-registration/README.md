# 05 · Outbox Registration

Kullanıcı kaydı yapan bir `user-service` ve `UserRegistered` olayını dinleyip (sahte) hoş geldin e-postası gönderen bir `email-service`. Veritabanına yazmak ile Kafka'ya mesaj göndermenin neden **tek bir işlem olamadığını** (dual write) kırarak gördüm, sonra **transactional outbox** ile düzelttim ve outbox'ın kendi sınırlarını (duplicate, çoklu publisher, tablo büyümesi) tek tek test ettim.

Testlerin hepsi Testcontainers ile gerçek Postgres 17 ve Kafka 4.3 üzerinde çalışıyor.

**Konular:** dual write, transactional outbox, polling publisher, at-least-once, `FOR UPDATE SKIP LOCKED`, CDC / Debezium, kısmi index, VACUUM

## Çalıştırma

Docker açık olmalı; container'ları Testcontainers kendisi başlatıyor.

```bash
./mvnw test                               # hepsi
./mvnw test -Dtest=OutboxTest             # tek bir sınıf
```

## Yapı

```
src/main/java/com/gorkemuysal/outbox
├── User.java, UserRepository.java
├── KafkaTopics.java                     ← user-registered topic'i (1 partition)
├── WelcomeEmailListener.java            ← sahte email-service (@KafkaListener)
├── CrashSimulator.java                  ← testlerde istenen noktada "çökme"
├── service
│   ├── DbFirstRegistrationService       ← Naif A: önce DB, sonra send()
│   ├── KafkaFirstRegistrationService    ← Naif B: önce send(), sonra DB
│   └── OutboxRegistrationService        ← kullanıcı + outbox satırı aynı transaction'da
└── outbox
    ├── OutboxEvent.java                 ← outbox_events tablosu + kısmi index
    ├── OutboxEventRepository.java       ← SKIP LOCKED sorgusu, parça parça silme
    ├── OutboxPublisher.java             ← @Scheduled polling publisher
    └── OutboxCleaner.java               ← yayınlanmış eski satırları silen job
src/test/java/com/gorkemuysal/outbox
├── DbFirstDualWriteTest                 ← kullanıcı var, olay yok
├── KafkaFirstDualWriteTest              ← olay var, kullanıcı yok
├── OutboxTest                           ← outbox çalışıyor + Kafka kapalıyken + publisher çökmesi
├── TwoPublishersTest                    ← iki publisher aynı anda
├── OutboxGrowthTest                     ← 1M satırda publisher sorgusu (EXPLAIN ANALYZE)
└── OutboxCleanupTest                    ← temizlik job'ı neyi siliyor, neyi silmiyor
```

## 1. Dual write: iki yön de bozuk

Kullanıcıyı Postgres'e yazmak ve olayı Kafka'ya göndermek iki ayrı sistemde iki ayrı işlem. Aralarında ortak bir transaction yok; hangi sırayla yaparsan yap, arada bir çökme ikisinden birini yarım bırakıyor.

| Yaklaşım | Arıza | Sonuç |
|---|---|---|
| **Naif A:** `@Transactional` içinde önce `save()`, sonra `send()` | Commit'ten hemen sonra Kafka ölüyor | Kullanıcı **var**, olay **yok** → e-posta hiç gitmedi |
| **Naif B:** önce `send().get()`, sonra `save()` | Kafka'ya gönderdikten sonra, DB yazımından önce çökme | Olay **var**, kullanıcı **yok** → var olmayan kullanıcıya e-posta gitti |

**Naif A'nın sürprizi:** `kafkaTemplate.send()` asenkron. Mesajı producer'ın bellekteki tamponuna koyup **hemen** dönüyor (`register()` 33 ms'de bitti); transaction commit oluyor, mesaj ise henüz yolda. Kafka o anda ölürse mesaj birkaç saniye sonra tampondan hata ile düşüyor ama kullanıcı çoktan kaydedilmiş. Bu **sessiz kayıp**: kullanıcıya hata dönmüyor, log'da sadece bir `could not be sent` satırı kalıyor.

Testi tasarlarken Kafka'yı `send()`'den **önce** durdurmak işe yaramadı: Kafka'nın öldüğünü fark etmiş producer `send()` içinde `max.block.ms` (60 sn) boyunca bloklayıp exception fırlattı ve transaction rollback oldu, yani tutarlı kaldı. Kaybı görmek için `linger.ms=5000` ile mesajı tamponda bekletip Kafka'yı `register()` döndükten **sonra** durdurmak gerekti. Gerçek hayatta pencere milisaniyeler; ama yeterince trafikte o pencereye düşen istekler her zaman olur.

**Naif B'de** `System.exit()` yerine `CrashSimulator` ile exception fırlattım: aynı Spring context'i test içinde öldürmeden aynı durumu (Kafka'ya gitti, DB'ye yazılmadı) gösteriyor. `@Transactional` rollback yapıyor ama Kafka'ya giden mesaj geri alınamıyor.

## 2. Transactional outbox (polling)

Kafka'ya göndermek yerine olayı **aynı veritabanına, aynı transaction'da** bir `outbox_events` tablosuna yazıyorum. Ya ikisi de commit olur ya ikisi de olmaz; dual write kayboldu. Kafka'ya taşıma işini ayrı bir `@Scheduled` publisher yapıyor:

```
register():   BEGIN → INSERT users → INSERT outbox_events → COMMIT
publisher:    SELECT ... WHERE published_at IS NULL → send().get() → published_at = now() → COMMIT
```

| Test | Sonuç |
|---|---|
| Normal kayıt | Kullanıcı ve outbox satırı birlikte yazıldı; publisher olayı gönderdi, e-posta gitti |
| Kafka `docker pause` ile donduruldu | `register()` **20 ms**'de başarılı döndü; olay 3 sn boyunca `published_at = NULL` bekledi; Kafka dönünce yayınlandı, e-posta **1 kez** gitti |

Kafka kapalıyken kayıt artık ne bloklanıyor ne kayboluyor. Kafka'nın erişilebilirliği kullanıcı isteğinin yolundan çıktı.

`docker stop` yerine `docker pause` kullandım: durdurulan container yeniden başlayınca **başka bir port** alıyor ve uygulama ona bağlanamıyor; dondurulan container aynı portla geri geliyor.

## 3. Boz yine: publisher gönderdi ama işaretleyemedi

`send().get()` ile `markPublished()` arasına tek seferlik bir çökme koydum:

```
1. send(...).get()     → Kafka olayı aldı
2. ── çökme ──         → transaction rollback, published_at hâlâ NULL
3. sonraki tur         → olay "bekliyor" görünüyor → tekrar gönderildi
```

Sonuç: aynı olay için **2 e-posta**. Outbox dual write'ı ortadan kaldırmadı, **publisher'ın içine taşıdı**: Kafka'ya göndermek ile `published_at`'i güncellemek yine iki ayrı sistem. Fark şu: artık hata güvenli tarafta. Olay kaybolmuyor, en kötü ihtimalle iki kez gidiyor → **at-least-once**.

Sırayı ters çevirmek (önce işaretle, sonra gönder) P3'teki `COMMIT_BEFORE` ile aynı şey olurdu: çökmede olay kaybolur (at-most-once). Duplicate'i engellemek publisher'ın değil **consumer'ın** işi (Faz 4: idempotent consumer / inbox).

## 4. Ölçekle: iki publisher

Uygulama 2 instance çalışınca 2 publisher olur. Testte zamanlayıcıyı kapatıp (`initial-delay-ms`) `publishPending()`'i iki thread'den aynı anda çağırdım, 50 bekleyen olayla:

| Publisher sorgusu | Gönderilen e-posta | Duplicate alan kullanıcı |
|---|---|---|
| `SELECT ... WHERE published_at IS NULL` | 100 | **50 / 50** ❌ |
| `... FOR UPDATE SKIP LOCKED` | 50 | **0** ✅ |

Düz `SELECT` hiçbir şey kilitlemiyor; iki publisher aynı 50 satırı görüp ikisi de hepsini gönderiyor. P1'deki "oku → karar ver → yaz" yarışının aynısı.

```sql
SELECT * FROM outbox_events
WHERE published_at IS NULL
ORDER BY id
LIMIT :batchSize
FOR UPDATE SKIP LOCKED
```

- `FOR UPDATE`: seçilen satırlar transaction bitene kadar kilitli. Kilit `@Transactional` sayesinde Kafka'ya gönderim boyunca tutuluyor.
- `SKIP LOCKED`: diğer publisher kilitli satırlarda **beklemiyor**, atlayıp kilitsiz olanları alıyor. P1/P2'deki `FOR UPDATE` bekletiyordu; burada amaç sırayla beklemek değil, işi paylaşmak.

**Bedelleri:** kilit Kafka gönderimi süresince açık kalıyor (Kafka yavaşlarsa DB transaction'ları uzar) ve iki publisher farklı satırları paralel gönderdiği için aynı kullanıcının olayları Kafka'ya **ters sırada** gidebilir. `SKIP LOCKED` "aynı anda iki kez" duplicate'ini önlüyor; bölüm 3'teki "çökme sonrası tekrar" duplicate'ini önlemiyor.

## 5. CDC (Debezium): ölçtüm, projeye eklemedim

Polling yerine Debezium'un Postgres **WAL**'ını okuyup outbox satırlarını Kafka'ya taşıdığı bir versiyonu ayrı bir kopyada çalıştırdım (Postgres `wal_level=logical`, Kafka Connect + Debezium 3.8 container'ı, Outbox Event Router). Debezium imajı ~2.5 GB olduğu ve o sırada indiremediğim için bu repoya eklemedim; ölçümler o kopyadan.

`register()` çağrısından e-postanın gönderilmesine kadar geçen süre (20 kayıt, medyan):

| Yöntem | Gecikme |
|---|---|
| Polling, 200 ms aralık | 227 ms |
| Debezium, varsayılan (`poll.interval.ms=500`) | **505 ms** |
| Debezium, `poll.interval.ms=10` | 23 ms |

Sürpriz: CDC varsayılan ayarla polling'den **yavaş** çıktı. Hızlı olması bedava değil, ayar gerektiriyor.

| | Polling | CDC (Debezium) |
|---|---|---|
| **Gecikme** | Aralığın yarısı ile tamamı arası; aralığı kısaltmak DB'ye daha çok sorgu demek | ~20 ms (ayarlanırsa) |
| **DB yükü** | Olay olmasa da her aralıkta bir `SELECT` | Tabloya sorgu yok, WAL'ı okuyor |
| **Karmaşıklık** | Bir sınıf, bir sorgu | Kafka Connect cluster'ı, connector config'i, `wal_level=logical`, replication slot |
| **Operasyonel yük** | Uygulamanın parçası | Ayrı izlenmesi gereken bir sistem; **Debezium durursa replication slot WAL'ın silinmesini engeller ve Postgres'in diski dolar** |
| **Sıra** | Tek publisher'da korunur, paralel publisher'da bozulabilir | WAL'daki commit sırasıyla |
| **Duplicate** | Çökme sonrası olabilir | Yine olabilir (Connect offset'i commit etmeden çökerse); at-least-once değişmiyor |

## 6. Temizlik: tablo sürekli büyürse ne olur?

`OutboxGrowthTest`: 1 milyon yayınlanmış satır + 1 bekleyen satır, publisher'ın sorgusu `EXPLAIN ANALYZE` ile:

| Durum | Plan | Okunan sayfa | Süre |
|---|---|---|---|
| 1M yayınlanmış + 1 bekleyen, index yok | Seq Scan | 13 324 (~100 MB) | **43 ms** |
| 1M satır `DELETE` edildi, VACUUM öncesi | Seq Scan | 13 324 | **24 ms** |
| `VACUUM` sonrası | Index Scan | 4 | 0.02 ms |
| **Kısmi index** ile, 1M satır dururken | Index Scan | 3 | **0.01 ms** |

**Okuma:**

- Bekleyen olay 1 tane ama publisher **her 200 ms'de ~100 MB** okuyordu. Outbox tablosu büyüdükçe olay olmasa bile DB yükü artıyor.
- **Silmek hemen işe yaramadı.** Postgres `DELETE` edilen satırları VACUUM çalışana kadar tabloda "ölü satır" olarak tutuyor; sorgu onları da taramaya devam etti.
- **Kısmi index** (`CREATE INDEX ... (id) WHERE published_at IS NULL`) sadece bekleyen satırları içeriyor; boyutu tablonun büyüklüğüne değil bekleyen olay sayısına bağlı. Hibernate'e `@Index(options = "where published_at is null")` ile oluşturttum.

Index sorguyu kurtardı ama tablo yine büyüyor (disk, yedekleme süresi, VACUUM maliyeti). `OutboxCleaner` saatte bir, **7 günden eski** ve **yayınlanmış** satırları **1000'erlik parçalar** halinde siliyor:

| `OutboxCleanupTest` satırı | Beklenen |
|---|---|
| 2500 adet 40 gün önce yayınlanmış | silindi (1000 + 1000 + 500, üç kısa transaction) |
| 1 gün önce yayınlanmış | kaldı (saklama süresi dolmadı) |
| 40 günlük ama **hiç yayınlanmamış** | **kaldı** |

- **Neden parça parça?** Tek `DELETE` ile milyonlarca satır silmek uzun bir transaction, dev bir WAL ve uzun süre tutulan kilitler demek.
- **Neden 7 gün bekleyerek?** Hata incelerken "bu olay ne zaman gitti?" sorusunu cevaplamak ve gerekirse olayı tekrar yayınlamak için.
- **Yayınlanmamış satır asla silinmez.** Silmek, olayı sessizce kaybetmek olurdu; dual write'ın ta kendisi. Bu satırlar silinmemeli, izlenmeli: "N dakikadan eski bekleyen olay sayısı" iyi bir alarm metriği.
- CDC'de `published_at` hiç dolmadığı için bu cleaner işe yaramaz; orada satır genelde aynı transaction'da eklenip hemen siliniyor (Debezium WAL'dan yine görüyor) ya da `created_at`'e göre temizleniyor.

## Yol üstünde öğrendiklerim (tuzaklar)

- **`@Entity`'yi unutmak** `Not a managed type: User` hatası veriyor; repository'nin değil entity'nin eksik olduğunu söylüyor.
- **Kod yapıştırırken eski satırı silmemek** publisher'ın her olayı iki kez göndermesine yol açtı. Bunu sadece "tam 2 e-posta" bekleyen test yakaladı; "e-posta geldi mi" diye bakan diğer iki test hata vermeden geçti. Duplicate'e karşı consumer'a güvenmenin bir sebebi daha.
- **JUnit test sırasını garanti etmiyor.** Tek seferlik çökme testi, başka bir testten kalan bekleyen olaya denk gelmesin diye önce "bekleyen olay kalmadı" diye bekliyor.
- **`docker stop` yerine `docker pause`:** durdurulan Kafka container'ı yeniden başlayınca farklı port alıyor.
- **`send()` iki farklı şekilde davranıyor:** Kafka'nın öldüğünü bilmeyen producer hemen dönüyor (sessiz kayıp), bilen producer `max.block.ms` (60 sn) bloklayıp exception fırlatıyor.

## Kendini test et

**Outbox varken consumer'ın neden yine de idempotent olması gerekir?**

Outbox **at-least-once**: olayın kaybolmamasını garanti ediyor, tek kez gitmesini değil. Duplicate'in en az üç kaynağı var: publisher Kafka'ya gönderip `published_at`'i işaretlemeden çökerse (bölüm 3), Kafka producer'ı retry yaparsa (idempotent producer bunu tek oturum için engelliyor), consumer işleyip offset'i commit etmeden çökerse (P3). CDC'de de aynı: Kafka Connect offset'ini commit etmeden çökerse olay tekrar okunuyor. Bu duplicate'ler sistemin doğası; çözüm consumer'da: olay ID'sini işlenmiş olarak kaydetmek (inbox) ya da işlemi zaten idempotent yapmak.

**Polling ile CDC arasında ne zaman hangisini seçersin?**

Varsayılan seçimim **polling**: bir sınıf ve bir sorgu, ayrı bir sistem yok, birkaç yüz ms gecikme çoğu iş için (e-posta, bildirim) sorun değil. Kısmi index ve temizlik job'ı ile yükü de kontrol altında. **CDC'yi** şu durumlarda seçerim: gecikme kritikse, olay hacmi polling sorgularını pahalı hale getirecek kadar yüksekse, birden çok servis/tablo için ortak bir olay altyapısı kuruluyorsa ya da ekip zaten Kafka Connect işletiyorsa. Bedeli ayrı bir sistemi izlemek; özellikle durmuş bir connector'ın replication slot yüzünden Postgres diskini doldurabileceğini bilmek.

**Outbox, olayların sırasını nasıl korur ve nerede bozabilir?**

Koruduğu yer: olaylar outbox'a commit sırasıyla yazılıyor, tek publisher `ORDER BY id` ile okuyup **sırayla ve senkron** (`.get()`) gönderiyor; key = `aggregate_id` olduğu için aynı kullanıcının olayları Kafka'da aynı partition'a, yani yazıldığı sırayla consumer'a gidiyor. CDC de WAL'ı commit sırasıyla okuyor.

Bozabileceği yerler:
- **Birden çok publisher (`SKIP LOCKED`):** aynı kullanıcının iki olayı farklı publisher'lara düşerse paralel gönderilir; sonraki olay önce gidebilir.
- **Asenkron gönderim:** `.get()` olmadan gönderip bir mesaj başarısız olursa, retry'da kendinden sonraki mesajların arkasına düşer.
- **Duplicate:** çökme sonrası tekrar gönderilen eski bir olay, ondan sonraki olaylardan **sonra** yeniden gelir (A, B, A).
- **ID sırası ≠ commit sırası:** `IDENTITY` değeri INSERT anında alınıyor; uzun süren bir transaction'ın düşük id'li satırı, kendinden sonra commit olan yüksek id'li satırdan **sonra** görünür hale gelir. Polling publisher yüksek id'yi önce yayınlamış olabilir. (CDC'de bu sorun yok, WAL commit sırası.)

Bu yüzden sıranın önemli olduğu consumer'lar olaydaki bir sürüm/sıra numarasına bakıp eskiyi atlayabilmeli.
