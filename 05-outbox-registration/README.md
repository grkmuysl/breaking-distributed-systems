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
| **Naif A:** `@Transactional` içinde önce `save()`, sonra `send()` | Commit'ten hemen sonra Kafka ölüyor | Kullanıcı **var**, olay **yok**; e-posta hiç gitmedi |
| **Naif B:** önce `send().get()`, sonra `save()` | Kafka'ya gönderdikten sonra, DB yazımından önce çökme | Olay **var**, kullanıcı **yok**; var olmayan bir kullanıcıya e-posta gitti |

**Naif A'nın sürprizi:** `kafkaTemplate.send()` asenkron. Mesajı producer'ın bellekteki tamponuna koyup **hemen** dönüyor (`register()` 33 ms'de bitti); transaction commit oluyor, mesaj ise henüz yolda. Kafka o anda ölürse mesaj birkaç saniye sonra tampondan hata ile düşüyor ama kullanıcı çoktan kaydedilmiş. Bu **sessiz kayıp**: kullanıcıya hata dönmüyor, log'da sadece bir `could not be sent` satırı kalıyor.

Testi tasarlarken Kafka'yı `send()`'den **önce** durdurmak işe yaramadı: Kafka'nın öldüğünü fark etmiş producer `send()` içinde `max.block.ms` (60 sn) boyunca bloklayıp exception fırlattı ve transaction rollback oldu, yani tutarlı kaldı. Kaybı görmek için `linger.ms=5000` ile mesajı tamponda bekletip Kafka'yı `register()` döndükten **sonra** durdurmak gerekti. Gerçek hayatta bu pencere yalnızca birkaç milisaniye, ama trafik yeterince yüksekse o pencereye denk gelen istekler mutlaka olur.

**Naif B'de** `System.exit()` yerine `CrashSimulator` ile exception fırlattım: aynı Spring context'i test içinde öldürmeden aynı durumu (Kafka'ya gitti, DB'ye yazılmadı) gösteriyor. `@Transactional` rollback yapıyor ama Kafka'ya giden mesaj geri alınamıyor.

## 2. Transactional outbox (polling)

Kafka'ya göndermek yerine olayı **aynı veritabanına, aynı transaction'da** bir `outbox_events` tablosuna yazıyorum. Böylece ya ikisi birden commit olur ya da hiçbiri olmaz; kullanıcı isteğinin içindeki dual write ortadan kalktı. Olayı Kafka'ya taşıma işini ayrı bir `@Scheduled` publisher yapıyor:

```
register():   BEGIN → INSERT users → INSERT outbox_events → COMMIT
publisher:    SELECT ... WHERE published_at IS NULL → send().get() → published_at = now() → COMMIT
```

| Test | Sonuç |
|---|---|
| Normal kayıt | Kullanıcı ve outbox satırı birlikte yazıldı; publisher olayı gönderdi, e-posta gitti |
| Kafka `docker pause` ile donduruldu | `register()` **20 ms**'de başarılı döndü. Olay 3 sn boyunca `published_at = NULL` olarak bekledi, Kafka geri gelince yayınlandı ve e-posta **1 kez** gitti |

Kafka kapalıyken kayıt isteği artık ne bekliyor ne de olayı kaybediyor. Kafka'nın erişilebilir olup olmaması, kullanıcının isteğini artık etkilemiyor.

Kafka'yı `docker stop` yerine `docker pause` ile durdurdum. Durdurulan bir container yeniden başlayınca **başka bir port** alıyor ve uygulama ona bağlanamıyor; dondurulan container ise aynı portla geri geliyor.

## 3. Boz yine: publisher gönderdi ama işaretleyemedi

`send().get()` ile `markPublished()` arasına tek seferlik bir çökme koydum:

```
1. send(...).get()     → Kafka olayı aldı
2. ── çökme ──         → transaction rollback, published_at hâlâ NULL
3. sonraki tur         → olay "bekliyor" görünüyor → tekrar gönderildi
```

Sonuç: aynı olay için **2 e-posta** gitti. Outbox dual write'ı ortadan kaldırmadı, onu **publisher'ın içine taşıdı**: Kafka'ya göndermek ile `published_at`'i güncellemek hâlâ iki ayrı sistemde iki ayrı işlem. Fark şu ki hata artık güvenli tarafta: olay kaybolmuyor, en kötü ihtimalle iki kez gidiyor. Bu garantinin adı **at-least-once**.

Sırayı ters çevirmek, yani önce işaretleyip sonra göndermek, kaybı geri getirirdi: işaretledikten sonra ve göndermeden önce çöken publisher olayı "gönderildi" sayar ve olay hiç gitmez (at-most-once). Tekrarları engellemek publisher'ın değil **consumer'ın** işi: consumer işlediği olayları kaydedip aynı olay tekrar gelince atlamalı (idempotent consumer / inbox, 06 · Loyalty Points'te).

## 4. Ölçekle: iki publisher

Uygulama iki instance olarak çalışınca iki publisher olur. Testte zamanlayıcıyı kapattım (`initial-delay-ms`) ve 50 bekleyen olay varken `publishPending()`'i iki thread'den aynı anda çağırdım:

| Publisher sorgusu | Gönderilen e-posta | Duplicate alan kullanıcı |
|---|---|---|
| `SELECT ... WHERE published_at IS NULL` | 100 | **50 / 50** ❌ |
| `... FOR UPDATE SKIP LOCKED` | 50 | **0** ✅ |

Düz `SELECT` hiçbir şeyi kilitlemiyor; iki publisher aynı 50 satırı görüyor ve ikisi de hepsini gönderiyor. Bu, klasik "önce oku, karar ver, sonra yaz" yarışı: iki taraf da aynı anda okuduğu için ikisi de işin kendisine kaldığını sanıyor.

```sql
SELECT * FROM outbox_events
WHERE published_at IS NULL
ORDER BY id
LIMIT :batchSize
FOR UPDATE SKIP LOCKED
```

- `FOR UPDATE`: seçilen satırlar transaction bitene kadar kilitli kalıyor. `@Transactional` sayesinde kilit, Kafka'ya gönderim süresince tutuluyor.
- `SKIP LOCKED`: diğer publisher kilitli satırlarda **beklemiyor**, onları atlayıp kilitsiz olanları alıyor. Düz `FOR UPDATE` ikinci transaction'ı bekletirdi; burada amaç sırayla beklemek değil, işi paylaşmak.

**Bedelleri:** Kilit Kafka'ya gönderim süresince açık kalıyor, yani Kafka yavaşlarsa veritabanı transaction'ları da uzuyor. Ayrıca iki publisher farklı satırları paralel gönderdiği için aynı kullanıcının olayları Kafka'ya **ters sırada** gidebilir. `SKIP LOCKED` aynı olayın aynı anda iki publisher tarafından gönderilmesini önlüyor, ama bölüm 3'teki çöküş sonrası tekrar gönderimi önlemiyor.

## 5. CDC (Debezium): ölçtüm, projeye eklemedim

Polling yerine Debezium'un Postgres **WAL**'ını okuyup outbox satırlarını Kafka'ya taşıdığı bir versiyonu ayrı bir kopyada çalıştırdım (Postgres `wal_level=logical`, Kafka Connect + Debezium 3.8 container'ı, Outbox Event Router). Debezium imajı ~2.5 GB olduğu ve o sırada indiremediğim için bu repoya eklemedim; ölçümler o kopyadan.

`register()` çağrısından e-postanın gönderilmesine kadar geçen süre (20 kayıt, medyan):

| Yöntem | Gecikme |
|---|---|
| Polling, 200 ms aralık | 227 ms |
| Debezium, varsayılan (`poll.interval.ms=500`) | **505 ms** |
| Debezium, `poll.interval.ms=10` | 23 ms |

Sürpriz: CDC varsayılan ayarlarla polling'den **yavaş** çıktı. CDC'nin hızlı olması kendiliğinden gelmiyor, ayar gerektiriyor.

| | Polling | CDC (Debezium) |
|---|---|---|
| **Gecikme** | Aralığın yarısı ile tamamı arası; aralığı kısaltmak DB'ye daha çok sorgu demek | ~20 ms (ayarlanırsa) |
| **DB yükü** | Olay olmasa da her aralıkta bir `SELECT` | Tabloya sorgu yok, WAL'ı okuyor |
| **Karmaşıklık** | Bir sınıf, bir sorgu | Kafka Connect cluster'ı, connector config'i, `wal_level=logical`, replication slot |
| **Operasyonel yük** | Uygulamanın parçası | Ayrı izlenmesi gereken bir sistem; **Debezium durursa replication slot WAL'ın silinmesini engeller ve Postgres'in diski dolar** |
| **Sıra** | Tek publisher'da korunur, paralel publisher'da bozulabilir | WAL'daki commit sırasıyla |
| **Duplicate** | Çökme sonrası olabilir | Yine olabilir (Connect offset'i commit etmeden çökerse); at-least-once değişmiyor |

## 6. Temizlik: tablo sürekli büyürse ne olur?

`OutboxGrowthTest`, tabloya 1 milyon yayınlanmış ve 1 bekleyen satır koyup publisher'ın sorgusunu `EXPLAIN ANALYZE` ile ölçüyor:

| Durum | Plan | Okunan sayfa | Süre |
|---|---|---|---|
| 1M yayınlanmış + 1 bekleyen, index yok | Seq Scan | 13 324 (~100 MB) | **43 ms** |
| 1M satır `DELETE` edildi, VACUUM öncesi | Seq Scan | 13 324 | **24 ms** |
| `VACUUM` sonrası | Index Scan | 4 | 0.02 ms |
| **Kısmi index** ile, 1M satır dururken | Index Scan | 3 | **0.01 ms** |

**Okuma:**

- Bekleyen olay 1 tane ama publisher **her 200 ms'de ~100 MB** okuyordu. Outbox tablosu büyüdükçe olay olmasa bile DB yükü artıyor.
- **Silmek hemen işe yaramadı.** Postgres `DELETE` edilen satırları VACUUM çalışana kadar tabloda "ölü satır" olarak tutuyor; sorgu onları da taramaya devam etti.
- **Kısmi index** (`CREATE INDEX ... (id) WHERE published_at IS NULL`) yalnızca bekleyen satırları içeriyor, bu yüzden boyutu tablonun büyüklüğüne değil bekleyen olay sayısına bağlı. Index'i Hibernate'in `@Index(options = "where published_at is null")` ile oluşturmasını sağladım.

Index sorguyu kurtardı, ama tablo büyümeye devam ediyor ve bu disk alanı, yedekleme süresi ve VACUUM maliyeti olarak geri dönüyor. Bu yüzden `OutboxCleaner` saatte bir çalışıp **7 günden eski** ve **yayınlanmış** satırları **1000'erlik parçalar** halinde siliyor:

| `OutboxCleanupTest` satırı | Beklenen |
|---|---|
| 2500 adet 40 gün önce yayınlanmış | silindi (1000 + 1000 + 500, üç kısa transaction) |
| 1 gün önce yayınlanmış | kaldı (saklama süresi dolmadı) |
| 40 günlük ama **hiç yayınlanmamış** | **kaldı** |

- **Neden parça parça?** Milyonlarca satırı tek bir `DELETE` ile silmek; uzun bir transaction, çok büyük bir WAL ve uzun süre tutulan kilitler demek.
- **Neden 7 gün bekleyerek?** Bir hatayı incelerken "bu olay ne zaman gönderildi?" sorusunu cevaplayabilmek ve gerekirse olayı tekrar yayınlayabilmek için.
- **Yayınlanmamış bir satır asla silinmez.** Onu silmek olayı sessizce kaybetmek olurdu, yani dual write'ın ta kendisi. Bu satırlar silinmemeli, izlenmeli: "N dakikadan eski bekleyen olay sayısı" iyi bir alarm metriği.
- CDC kullanılınca `published_at` hiç doldurulmadığı için bu temizlik job'ı işe yaramaz. Orada satır genellikle aynı transaction'da eklenip hemen siliniyor (Debezium eklemeyi WAL'dan yine de görüyor) ya da `created_at`'e göre temizleniyor.

## Yol üstünde öğrendiklerim (tuzaklar)

- **`@Entity`'yi unutmak** `Not a managed type: User` hatası veriyor. Hata repository'de görünse de eksik olan entity'deki anotasyon.
- **Kod yapıştırırken eski satırı silmeyi unutmak** publisher'ın her olayı iki kez göndermesine yol açtı. Bunu yalnızca tam olarak 2 e-posta bekleyen test yakaladı; "e-posta geldi mi?" diye bakan diğer iki test hata vermeden geçti. Tekrarlara karşı consumer'ın idempotent olmasına güvenmek için bir sebep daha.
- **JUnit test sırasını garanti etmiyor.** Tek seferlik çökme testi, başka bir testten kalan bekleyen olaya denk gelmesin diye önce "bekleyen olay kalmadı" diye bekliyor.
- **`docker stop` yerine `docker pause`:** durdurulan Kafka container'ı yeniden başlayınca farklı bir port alıyor ve uygulama ona bağlanamıyor.
- **`send()` iki farklı şekilde davranıyor:** Kafka'nın öldüğünü henüz fark etmemiş bir producer hemen dönüyor ve mesaj sessizce kayboluyor. Fark etmiş bir producer ise `max.block.ms` (60 sn) boyunca bekleyip exception fırlatıyor.

## Kendini test et

**Outbox varken consumer'ın neden yine de idempotent olması gerekir?**

Outbox **at-least-once** çalışır: olayın kaybolmayacağını garanti eder, tek kez gideceğini değil. Tekrarın en az üç kaynağı var. Birincisi, publisher olayı Kafka'ya gönderip `published_at`'i işaretleyemeden çökerse (bölüm 3). İkincisi, Kafka producer'ı ağ hatası yüzünden yeniden gönderirse (idempotent producer bunu yalnızca tek bir oturum içinde engelliyor). Üçüncüsü, consumer mesajı işleyip offset'i commit edemeden çökerse. CDC'de de durum aynı: Kafka Connect offset'ini commit etmeden çökerse olay yeniden okunuyor. Bu tekrarlar sistemin doğasında var, çözümü de consumer'da: işlenen olayın ID'sini kaydedip tekrarını atlamak (inbox) ya da işlemin kendisini idempotent yapmak.

**Polling ile CDC arasında ne zaman hangisini seçersin?**

Varsayılan seçimim **polling**. Tek bir sınıf ve tek bir sorgudan oluşuyor, işletilecek ayrı bir sistem gerektirmiyor ve birkaç yüz milisaniyelik gecikme çoğu iş için (e-posta, bildirim) sorun değil. Kısmi index ve temizlik job'ı ile veritabanı yükü de kontrol altında kalıyor. **CDC'yi** şu durumlarda seçerim: gecikme kritikse, olay hacmi polling sorgularını pahalı hale getirecek kadar yüksekse, birden çok servis/tablo için ortak bir olay altyapısı kuruluyorsa ya da ekip zaten Kafka Connect işletiyorsa. Bedeli, ayrı bir sistemi izlemek zorunda kalmak. Özellikle durmuş bir connector'ın, replication slot yüzünden Postgres'in diskini doldurabileceğini bilmek gerekiyor.

**Outbox, olayların sırasını nasıl korur ve nerede bozabilir?**

Koruduğu yer: olaylar outbox'a commit sırasıyla yazılıyor. Tek bir publisher onları `ORDER BY id` ile okuyup **sırayla ve senkron** olarak (`.get()` ile) gönderiyor. Mesaj key'i `aggregate_id` olduğu için aynı kullanıcının olayları Kafka'da aynı partition'a düşüyor ve consumer'a yazıldıkları sırayla ulaşıyor. CDC de WAL'ı commit sırasıyla okuyor.

Bozabileceği yerler:
- **Birden çok publisher (`SKIP LOCKED`):** aynı kullanıcının iki olayı farklı publisher'lara düşerse paralel gönderilir; sonraki olay önce gidebilir.
- **Asenkron gönderim:** Mesajlar `.get()` ile beklenmeden gönderilir ve biri başarısız olursa, yeniden gönderildiğinde kendinden sonraki mesajların arkasına düşer.
- **Tekrar:** Çöküş sonrası yeniden gönderilen eski bir olay, kendisinden sonraki olaylardan **sonra** tekrar gelir (A, B, A).
- **ID sırası commit sırası değildir:** `IDENTITY` değeri INSERT anında alınıyor. Uzun süren bir transaction'ın düşük id'li satırı, kendisinden sonra commit olan yüksek id'li bir satırdan **sonra** görünür hale gelebilir ve polling publisher yüksek id'li olayı önce yayınlamış olabilir. CDC'de bu sorun yok, çünkü WAL commit sırasını izliyor.

Bu yüzden sıranın önemli olduğu consumer'lar, olaydaki bir sürüm ya da sıra numarasına bakıp kendisinden eski bir olayı atlayabilmeli.
