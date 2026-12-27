# Breaking Distributed Systems
Dağıtık sistem problemlerini önce bozup sonra düzelttiğim projeler.

| # | Proje | Problem | Durum |
|---|-------|---------|-------|
| 01 | [ticket-overselling](01-ticket-overselling) | Lost update, overselling | ✅ |
| 02 | [transfer-deadlock](02-transfer-deadlock) | Deadlock, write skew, ledger | ✅ |
| 03 | [kafka-ordering](03-kafka-ordering) | Sıralama, consumer group, offset commit | ✅ |
| 04 | broker-crash-lab | acks, ISR, `min.insync.replicas`, idempotent producer | 📖 teorik |
| 05 | [outbox-registration](05-outbox-registration) | Dual write, transactional outbox, SKIP LOCKED, CDC | ✅ |
| 06 | [loyalty-points](06-loyalty-points) | Idempotent consumer, inbox, Idempotency-Key, DLT | ✅ |
| 07 | [hotel-booking](07-hotel-booking) | Choreography saga, telafi, semantic lock | ✅ |
| 08 | [trip-booking](08-trip-booking) | Orchestration saga, durum makinesi, timeout, pivot adım | ✅ |
| 09 | [checkout-service](09-checkout-service) | Timeout, retry fırtınası, circuit breaker, bulkhead, mutabakat | ✅ |
| 10 | [trip-tracing](10-trip-tracing) | Uçtan uca tracing, outbox ve trace context, traceId/sagaId logları, Grafana panosu | ✅ |
| 11 | [food-ordering](11-food-ordering) | Bitirme: 5 servis, saga, outbox/inbox, idempotency, Testcontainers ile çöküş ve kaos testleri, tutarlılık denetimi | ✅ |
...

## Öğrendiklerim

### 01 · Ticket Overselling
- `SELECT → kontrol → UPDATE` akışı, READ COMMITTED'da 500 eşzamanlı istekte 100 koltuk için **500 bilet** sattı; sayaç ise sadece ~53 azaldı. Lost update veride iz bırakmıyor, kanıt ayrı bir `tickets` tablosundan geldi.
- 4 düzeltmenin hepsi doğru çalıştı. En hızlısı tek bir **atomik UPDATE** (`... WHERE remaining > 0`) oldu; tek satıra yoğun yükte optimistic locking istek başına ~1.4 retry yaptı.
- Kural: tek SQL'e sığıyorsa atomik UPDATE, arada mantık ve sık çakışma varsa pessimistic, nadir çakışmada optimistic, çok satıra bağlı kurallarda (write skew) SERIALIZABLE.
- [Detaylar ve ölçümler →](01-ticket-overselling/README.md)

### 02 · Transfer Deadlock
- Önce gönderen, sonra alıcıyı `FOR UPDATE` ile kilitlemek, 100 zıt yönlü transferde **~90 deadlock** üretti ve ~30 sn sürdü: Postgres her deadlock'u ancak 1 sn'lik `deadlock_timeout`'tan sonra çözüyor. Toplam para hiç değişmedi; deadlock veriyi bozmuyor, işlemi başarısız yapıyor.
- Kilitleri **hesap ID'sine göre sıralı** almak deadlock'u sıfıra indirdi ve aynı işi ~200 kat hızlı (~0,16 sn) yaptı.
- Bakiyeyi kayıtların toplamı yapan **ledger**'da kilitlenecek bakiye satırı yok; kilit kaldırılınca 100 TL'lik hesaptan 13–16 kez 10 TL çekilebildi (write skew). Mutabakat sorguları bunu yakalamadı: "defter tutarlı" ile "kurallara uyuldu" ayrı kontroller.
- [Detaylar ve ölçümler →](02-transfer-deadlock/README.md)

### 03 · Kafka Ordering
- Sıra Kafka'da **partition başına** garanti; key'siz mesajlar 3 paralel consumer'da 300 olaydan 60'ının sırasını bozdu, `orderId`'yi key yapmak sıfıra indirdi. Sürpriz: varsayılan *sticky partitioner* küçük yükte key'siz mesajların hepsini tek partition'a yazdığı için "6 partition + key yok" tek başına hiçbir şeyi bozmadı.
- Partition sayısı paralel consumer sayısının üst sınırı: 6 partition'a 8 consumer koyunca 2'si boşta kaldı. `close()` çağırmadan ölen consumer'ın partition'ları **45 sn** (`session.timeout.ms`) sahipsiz kaldı; shutdown hook + `wakeup()` ile rebalance hemen geldi.
- Kayıp auto-commit'ten değil, **işlemeyi bitirmeden commit etmekten** geliyor: önce commit → 50 kayıp, auto-commit + işi thread pool'a devretmek → 750 kayıp, önce işle sonra commit → 0 kayıp ama 50 çift işleme. Doğru seçim at-least-once + idempotent consumer.
- [Detaylar ve ölçümler →](03-kafka-ordering/README.md)

### 04 · Broker Crash Lab (teorik)
- Uygulamadım, teorik çalıştım. `acks=all` tek başına yetmez: ISR'de yalnızca lider kalmışsa "hepsi" = 1 replica olur; `min.insync.replicas=2` bu durumda yazmayı reddedip kaybı hataya çevirir.
- Kafka 3.0+'da `acks=all` ve idempotent producer varsayılan; retry kaynaklı duplicate'leri tek producer oturumu içinde engelliyor.
- Kafka'nın exactly-once'ı yalnızca Kafka → Kafka akışlarını kapsıyor; veritabanına yazan bir consumer'da Kafka commit'i ile DB yazması yine iki ayrı işlem.

### 05 · Outbox Registration
- Dual write iki yönde de bozuk: önce DB → `send()` asenkron olduğu için commit'ten sonra ölen Kafka **sessiz kayıp** yarattı; önce Kafka → DB yazılmadan çökünce var olmayan kullanıcıya e-posta gitti.
- Outbox (kullanıcı + olay aynı transaction'da) kaybı bitirdi: Kafka dondurulmuşken kayıt 20 ms'de döndü, olay Kafka dönünce gitti. Ama publisher gönderip işaretlemeden çökünce aynı olay **2 kez** gitti: outbox at-least-once, consumer yine idempotent olmalı.
- İki publisher aynı anda 50 olayın **50'sini de** iki kez gönderdi; `FOR UPDATE SKIP LOCKED` sıfıra indirdi (bedeli: paralel publisher'da sıra bozulabilir).
- 1M yayınlanmış satırda publisher sorgusu her turda ~100 MB okudu (43 ms); `DELETE` VACUUM'a kadar işe yaramadı. Kısmi index (`WHERE published_at IS NULL`) 0.01 ms'ye indirdi; eski satırları parça parça silen bir temizlik job'ı ekledim. Debezium (CDC) varsayılan ayarla polling'den yavaş çıktı (505 vs 227 ms), ayarla 23 ms.
- [Detaylar ve ölçümler →](05-outbox-registration/README.md)

### 06 · Loyalty Points
- Consumer DB commit'inden sonra, offset commit'inden önce çökünce mesaj tekrar geldi ve tek sipariş **20 puan** getirdi. Inbox (`processed_messages`, puanla aynı transaction'da) ve `UNIQUE(order_id)` ledger ikisi de 10'da tuttu.
- Fark: aynı sipariş **yeni bir `eventId`** ile tekrar yayınlanınca inbox 20 verdi, ledger 10. Inbox mesajı, ledger iş olayını tanıyor; doğal bir iş anahtarı varsa işlemi kendisi idempotent yapmak daha sağlam.
- `Idempotency-Key` için "bak → işle → kaydet" sırayla gelen retry'da çalıştı ama **aynı anda** gelen iki istekte 60 puan düştü. Key'i işlemden önce ve aynı transaction'da `INSERT` etmek (PK kilit gibi) ikinci isteği bekletip aynı yanıtı döndürdü.
- Bozuk mesaj: sınırsız retry partition'ı tıkadı, Spring varsayılanı 10 denemeden sonra mesajı **sessizce atladı**. Sınırlı retry + kalıcı hataları doğrudan DLT'ye göndermek hattı açtı ve mesajı sebebiyle birlikte sakladı.
- [Detaylar ve ölçümler →](06-loyalty-points/README.md)

### 07 · Hotel Booking
- Üç servise yayılan rezervasyonu olaylarla ilerleyen yerel transaction'lara böldüm (choreography saga); taşıma katmanı P5'in outbox'ı ve P6'nın inbox'ı. Rollback yok: ödeme reddedilince oda **telafi** ile geri veriliyor, sadece tamamlanmış adımlar telafi ediliyor.
- Telafi yeni bir `eventId` ile tekrar gelince 1 odalı otelde **2 oda** göründü. "Sayıyı 1 artır" yerine "bu rezervasyonun blokesini kaldır" telafiyi idempotent yaptı.
- Saga isolation sağlamıyor: Alice'in ödemesi sürerken gelen Bob reddedildi, Alice'in ödemesi düşünce oda **boş kaldı**. `HELD` durumunu **semantic lock** olarak kullanıp Bob'u bekletmek bunu çözdü.
- "Bu rezervasyon şu an hangi adımda?" sorusunun tek bir cevap yeri yok; üç servisin logunu birleştirmek gerekti.
- [Detaylar ve ölçümler →](07-hotel-booking/README.md)

### 08 · Trip Booking
- Aynı problemi bu kez bir orkestratörle çözdüm: servisler sadece komut alıp cevap veriyor, sıra ve saga durumu tek yerde. "Şu an hangi adımda?" sorusunun cevabı P7'de üç servise dağılmıştı, burada tek satır.
- Araç bulunamayınca otel ve uçuş **ters sırayla** iptal ediliyor. Orkestratör dursa da saga kaldığı yerden devam ediyor, çünkü durum tabloda, cevaplar Kafka'da, komutlar outbox'ta bekliyor.
- Timeout "olmadı" değil **"bilmiyorum"** demek: susan oteli "ayırmadı" saymak sahipsiz bir rezervasyon bıraktı; ona da iptal göndermek sorunu çözdü.
- Geri alınamayan bir adım (pivot) varsa öncekiler telafi edilebilir, sonrakiler başarana kadar tekrar denenebilir olmalı.
- [Detaylar ve P7 karşılaştırması →](08-trip-booking/README.md)

### 09 · Checkout Service
- Timeout'suz bir PSP çağrısı 15 sn susunca 10 thread'in hepsi bekledi ve ödemeyle ilgisi olmayan `/ping` bile cevap alamadı. Timeout servisi kurtardı ama cevabı **"bilmiyorum"** yaptı: `504 UNKNOWN`.
- Naif retry, cevabı kaybolan ödemeyi **2 kez** çekti; retry döngüsünün dışında bir kez üretilen `Idempotency-Key` 1'de tuttu.
- Kapasitesi 10 olan PSP'ye 50 müşteri: sabit aralıklı retry **320 istek** gönderdi ve 10 müşteri ödeme yapamadı; exponential backoff + jitter 217 istekle 50'sini de geçirdi, bedeli daha uzun süre.
- Circuit breaker 5 hatadan sonra PSP'yi aramayı bıraktı (~500 ms → ~5 ms) ve müşteriye kesin bir **`NOT_CHARGED`** söyleyebildi. Bulkhead, timeout olmadan bile PSP'yi bekleyen thread'leri 5'te tuttu.
- Ödeme PSP'den önce tabloya yazılıyor; mutabakat job'ı `UNKNOWN` ödemeleri PSP'ye sorup `PAID` ya da `NOT_CHARGED` yaptı, tekrar çekmeden.
- [Detaylar ve ölçümler →](09-checkout-service/README.md)

### 10 · Trip Tracing
- P8'in saga'sına OpenTelemetry ekleyince tek bir seyahat **9 ayrı trace**'e bölündü: trace kimliği Kafka header'ında taşınıyordu ama outbox, mesajı müşterinin isteği bittikten sonra başka bir thread'de gönderiyor. `traceparent`'ı outbox satırına yazıp publisher'da devam etmek bunu tek trace'e indirdi.
- Jaeger'da her span birkaç ms, seyahat ~1 sn: zamanın çoğu outbox'ta publisher'ın sırasını beklerken geçiyor (~680 ms). Aralığı 100 ms'den 10 ms'ye indirmek seyahati ~0,4 sn'ye düşürdü.
- Her log satırına `traceId` ve `sagaId` ekledim. traceId ile arama 5 satır getirdi, sagaId ile 10: timeout ve telafi ayrı trace'lerde. Bir saga birden fazla trace'ten oluşabiliyor.
- Saga süresi, telafi oranı, timeout ve consumer lag için Prometheus + Grafana panosu kurdum. Geri dönen sagalar daha az adım atmasına rağmen telafi mesajları yüzünden ~0,35 sn daha uzun sürüyor. Yolda Türkçe locale yüzünden `outcome="faıled"` yazan bir bug çıktı.
- [Detaylar ve ölçümler →](10-trip-tracing/README.md)

### 11 · Food Ordering (bitirme)
- Beş servis (order, payment, restaurant, courier, notification), her birinin kendi veritabanı; şef order, bildirimler koreografi. Outbox, inbox (`tür:siparişId`), şartlı UPDATE, bankaya ve istemciden gelen idempotency anahtarları, DLT, menü kopyası ve outbox üzerinden taşınan tracing.
- Para iki kez çekilmesin diye beş ayrı tekrar kaynağı saydım (istemci, relay, Kafka, banka çağrısı, kurtarma işi) ve her birine ayrı bir idempotency mekanizması koydum. Banka anahtarını rastgele yapınca, banka cevap verirken payment'ı öldüren test **2 bloke** buldu; siparişten türeyen anahtarla 1.
- "Var mı diye bak, yoksa yaz" eşzamanlı isteklerde kaybediyor: benzersizlik kısıtı olmadan aynı anahtarlı iki eşzamanlı sipariş isteği ilk turda **2 sipariş** üretti. Asıl korumayı veritabanı kısıtı sağlıyor.
- Sistem testleri gerçek container'ları `docker kill` ile öldürüyor. Kaos testi (24 sipariş, 6 öldürme, Kafka dahil) tek bir seed'den üretiliyor; dış denetçi beş veritabanını okuyup D1–D7 kurallarını kontrol ediyor.
- Kaos testinin bulduğu hata kodda değildi: SIGKILL ile ölen tüketiciyi Kafka 45 sn bekledi, restoran partition'larını ~80 sn sonra aldı ve 90 sn'lik restoran süresi doldu. Saga'nın zaman aşımları altyapının toparlanma süresinden uzun olmalı.
- [Detaylar, ADR'ler ve blog yazısı →](11-food-ordering/README.md)
