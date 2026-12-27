# Breaking Distributed Systems

Dağıtık sistemlerde sık görülen problemleri öğrenmek için yaptığım küçük projeler. Her projede aynı yolu izliyorum:

1. **Boz:** sistemin naif sürümünü yazıp onu zorlayan bir test hazırlıyorum (eşzamanlı istekler, çöküşler, yavaş bağımlılıklar).
2. **Ölç:** hatayı bir sayıya çeviriyorum, örneğin "100 koltuk için 500 bilet satıldı".
3. **Düzelt:** farklı çözümleri karşılaştırıp işe yarayan en basitini seçiyorum ve bedelini not ediyorum.
4. **Kanıtla:** aynı testin artık geçtiğini, düzeltmeyi geri alınca da yeniden düştüğünü gösteriyorum.

Son proje (11) öncekilerin hepsini tek bir sistemde birleştiriyor ve servislerin rastgele öldürüldüğü testlerden geçiyor.

| # | Proje | Konu | Durum |
|---|-------|------|-------|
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

## Öğrendiklerim

### 01 · Ticket Overselling

**Problem:** Aynı anda gelen satın alma istekleri, sınırlı sayıdaki koltuğu birden fazla kez satabilir mi?

- İlk sürüm her istekte önce kalan koltuk sayısını okuyor (`SELECT`), sayının sıfırdan büyük olup olmadığını uygulama kodunda kontrol ediyor ve ardından sayıyı bir azaltıyordu (`UPDATE`). READ COMMITTED izolasyonunda 500 eşzamanlı istek gönderdiğimde, yalnızca 100 koltuk olmasına rağmen **500 bilet** satıldı. Sayaç ise sadece ~53 azaldı, çünkü istekler aynı eski değeri okuyup birbirinin yazdığını ezdi (lost update).
- Lost update veride iz bırakmıyor: sayaca bakınca her şey normal görünüyor. Hatanın kanıtı, satılan her bileti ayrıca kaydettiğim bir `tickets` tablosundan geldi.
- Denediğim dört düzeltmenin dördü de doğru sonuç verdi. En hızlısı, kontrolü ve azaltmayı tek bir SQL cümlesinde yapan **atomik UPDATE** oldu (`UPDATE ... SET remaining = remaining - 1 WHERE remaining > 0`). Optimistic locking ise tek satıra yoğun yük binince her istek için ortalama ~1,4 kez yeniden denemek zorunda kaldı.
- Vardığım kural: iş tek bir SQL cümlesine sığıyorsa atomik UPDATE kullan. Okuma ile yazma arasında uygulama mantığı varsa ve çakışma sıksa pessimistic locking, çakışma nadirse optimistic locking kullan. Kural birden fazla satıra bağlıysa (write skew) SERIALIZABLE gerekir.
- [Detaylar ve ölçümler →](01-ticket-overselling/README.md)

### 02 · Transfer Deadlock

**Problem:** İki hesap arasında aynı anda ters yönlerde para transferi yapılırsa ne olur?

- Her transfer önce gönderenin, sonra alıcının satırını `SELECT ... FOR UPDATE` ile kilitliyordu. A'dan B'ye ve B'den A'ya giden transferler birbirinin kilidini beklemeye başlayınca, 100 zıt yönlü transferde **~90 deadlock** oluştu ve iş ~30 saniye sürdü. Postgres her deadlock'u ancak 1 saniyelik `deadlock_timeout` dolduktan sonra fark edip çözüyor; yavaşlığın sebebi bu.
- Toplam para hiç değişmedi. Deadlock veriyi bozmuyor, işlemlerden birini iptal ediyor.
- Kilitleri her zaman **hesap ID'sine göre küçükten büyüğe** almak deadlock'u sıfıra indirdi. Aynı iş ~0,16 saniyede, yani ~200 kat daha hızlı bitti.
- Bakiyeyi tek bir satırda tutmak yerine hareketlerin toplamı olarak hesaplayan bir **ledger** tasarımında kilitlenecek bir bakiye satırı yok. Kilidi kaldırınca 100 TL'lik bir hesaptan aynı anda 13–16 kez 10 TL çekilebildi (write skew). Mutabakat sorguları bunu yakalamadı, çünkü defterdeki kayıtlar kendi içinde tutarlıydı. "Defter tutarlı" ile "iş kuralına uyuldu" ayrı ayrı kontrol edilmesi gereken iki şey.
- [Detaylar ve ölçümler →](02-transfer-deadlock/README.md)

### 03 · Kafka Ordering

**Problem:** Kafka, aynı siparişe ait olayları gönderildiği sırayla teslim eder mi?

- Kafka sırayı yalnızca **aynı partition içinde** garanti ediyor. Key'siz gönderilen mesajlar farklı partition'lara dağıldı ve 3 paralel consumer'da 300 olaydan 60'ı yanlış sırada işlendi. `orderId`'yi mesaj key'i yapınca aynı siparişin olayları hep aynı partition'a gitti ve sırası bozulan olay kalmadı.
- Beklemediğim bir sonuç: Kafka'nın varsayılan *sticky partitioner*'ı düşük yükte key'siz mesajların hepsini tek bir partition'a yazıyor. Bu yüzden "6 partition ve key yok" düzeni tek başına sırayı bozmadı; bozulma, yük artıp mesajlar dağılınca ortaya çıktı.
- Partition sayısı, paralel çalışabilecek consumer sayısının üst sınırı. 6 partition'lık bir topic'e 8 consumer bağlayınca 2'si hiç mesaj almadan boşta bekledi.
- `close()` çağırmadan ölen bir consumer gruptan ayrıldığını Kafka'ya söyleyemiyor. Kafka onu `session.timeout.ms` süresi (**45 saniye**) boyunca bekledi ve bu sürede o consumer'ın partition'ları işlenmedi. Uygulama kapanırken shutdown hook içinde `wakeup()` çağırıp consumer'ı düzgün kapatınca partition'lar hemen başka bir consumer'a geçti.
- Mesaj kaybının sebebi auto-commit'in kendisi değil, **mesajı işlemeyi bitirmeden offset'i commit etmek**. Önce commit edip sonra işleyince 50 mesaj kayboldu. Auto-commit açıkken işi bir thread pool'a devretmek 750 mesaj kaybettirdi. Önce işleyip sonra commit edince hiç mesaj kaybolmadı, ama çöküş sonrası 50 mesaj iki kez işlendi. Doğru seçim bu son yöntem (at-least-once), ama tekrarlara karşı consumer'ın idempotent olması gerekiyor.
- [Detaylar ve ölçümler →](03-kafka-ordering/README.md)

### 04 · Broker Crash Lab (teorik)

**Problem:** Kafka "mesajı aldım" dediğinde mesaj gerçekten güvende midir?

- Bu projeyi kodlamadım, konuyu teorik olarak çalıştım.
- `acks=all` ayarı, mesajın senkron durumdaki (ISR) bütün kopyalara yazılmasını bekler. Ama ISR'de yalnızca lider kalmışsa "bütün kopyalar" tek bir kopya demektir ve lider çökerse mesaj kaybolur. `min.insync.replicas=2` bu durumda yazmayı reddeder: sessiz bir kayıp yerine üreticiye açık bir hata döner.
- Kafka 3.0'dan itibaren `acks=all` ve idempotent producer varsayılan olarak açık. Idempotent producer, ağ hatası yüzünden yapılan tekrar gönderimlerin aynı mesajı iki kez yazmasını engelliyor, ama yalnızca aynı producer oturumu içinde.
- Kafka'nın exactly-once desteği yalnızca Kafka'dan okuyup yine Kafka'ya yazan akışları kapsıyor. Veritabanına yazan bir consumer'da offset commit'i ile veritabanı yazısı yine iki ayrı işlem olarak kalıyor.

### 05 · Outbox Registration

**Problem:** Bir işlem hem veritabanına yazıp hem Kafka'ya mesaj göndermek zorundaysa ikisi nasıl tutarlı kalır (dual write)?

- Dual write iki sırada da bozuk çıktı. Önce veritabanına yazıp sonra mesaj gönderince: `send()` asenkron çalıştığı için, veritabanı commit'inden sonra Kafka ölünce mesaj **sessizce kayboldu**. Önce mesaj gönderip sonra veritabanına yazınca: veritabanı yazısından önce çöküşte, hiç kaydedilmemiş bir kullanıcıya hoş geldin e-postası gitti.
- Transactional outbox'ta kullanıcı kaydı ve "gönderilecek olay" aynı veritabanı transaction'ında yazılıyor; ayrı bir publisher olayı sonra Kafka'ya gönderiyor. Bu kaybı bitirdi: Kafka dondurulmuşken bile kayıt isteği 20 ms'de cevap döndü, olay Kafka geri gelince gönderildi.
- Ama publisher olayı gönderip "gönderildi" diye işaretleyemeden çökünce aynı olay **2 kez** gitti. Outbox mesaj kaybını önlüyor ama tekrarı önlemiyor (at-least-once); consumer'ın yine idempotent olması gerekiyor.
- İki publisher aynı anda çalışınca 50 olayın **50'sini de** ikişer kez gönderdi. Publisher'ın satırları `FOR UPDATE SKIP LOCKED` ile kilitleyerek alması, her satırın tek bir publisher'a düşmesini sağladı ve tekrarları sıfıra indirdi. Bedeli: paralel publisher'larda olayların sırası bozulabilir.
- Tabloda bir milyon gönderilmiş satır birikince publisher'ın sorgusu her turda ~100 MB veri okudu (43 ms). Satırları `DELETE` ile silmek VACUUM çalışana kadar fayda etmedi. Yalnızca gönderilmemiş satırları kapsayan kısmi bir index (`WHERE published_at IS NULL`) sorguyu 0,01 ms'ye indirdi. Eski satırları küçük parçalar halinde silen bir temizlik job'ı da ekledim.
- Polling yerine veritabanının değişiklik günlüğünü okuyan Debezium (CDC), varsayılan ayarlarla polling'den yavaş çıktı (505 ms'ye karşı 227 ms). Ayarlarını düzenleyince gecikme 23 ms'ye düştü.
- [Detaylar ve ölçümler →](05-outbox-registration/README.md)

### 06 · Loyalty Points

**Problem:** Aynı mesaj consumer'a iki kez gelirse müşteriye iki kez puan verilir mi?

- Consumer puanı veritabanına yazdıktan sonra, ama Kafka'ya offset'i commit etmeden önce çöktüğünde, mesaj yeniden geldi ve tek bir sipariş **20 puan** kazandırdı (doğrusu 10).
- İki çözüm de puanı 10'da tuttu. Birincisi inbox: işlenen mesajları `processed_messages` tablosuna, puanla aynı transaction'da kaydedip tekrar gelen mesajı atlamak. İkincisi `UNIQUE(order_id)` kısıtı olan bir ledger: aynı sipariş için ikinci puan kaydını veritabanının reddetmesi.
- İkisinin farkı şurada ortaya çıktı: aynı sipariş **yeni bir `eventId`** ile tekrar yayınlanınca inbox onu yeni bir mesaj sandı ve 20 puan verdi, ledger ise 10'da tuttu. Inbox mesajı tanıyor, ledger ise iş olayını (siparişi). Doğal bir iş anahtarı varsa işlemi o anahtarla idempotent yapmak daha sağlam.
- HTTP tarafında `Idempotency-Key` için "önce anahtara bak, yoksa işle, sonra kaydet" yaklaşımı, sırayla gelen tekrar denemelerde çalıştı. Ama **aynı anda** gelen iki istekte ikisi de anahtarı bulamadı ve 60 puan düştü. Anahtarı işlemden önce ve aynı transaction'da `INSERT` etmek bunu çözdü: primary key bir kilit gibi davranıp ikinci isteği bekletti ve ona ilk isteğin cevabını döndürdü.
- İşlenemeyen bozuk bir mesajı sınırsız tekrar denemek partition'ı tıkadı, arkasındaki mesajlar da bekledi. Spring'in varsayılan davranışı ise 10 denemeden sonra mesajı **sessizce atlamak**. Tekrar sayısını sınırlayıp kalıcı hataları (ör. okunamayan mesaj) beklemeden bir Dead Letter Topic'e (DLT) göndermek hattı açtı ve mesajı hata sebebiyle birlikte sakladı.
- [Detaylar ve ölçümler →](06-loyalty-points/README.md)

### 07 · Hotel Booking

**Problem:** Üç servise yayılan bir rezervasyon, ortak bir transaction olmadan nasıl tutarlı kalır?

- Rezervasyonu, her servisin kendi yerel transaction'ını yaptığı ve bir sonrakini olay yayınlayarak tetiklediği adımlara böldüm (choreography saga). Mesajlar outbox ile gönderiliyor, inbox ile tekrarlara karşı korunuyor.
- Saga'da rollback yok. Ödeme reddedilince oda, önceki adımı tersine çeviren bir **telafi** işlemiyle geri veriliyor. Yalnızca tamamlanmış adımlar telafi ediliyor.
- Telafi mesajı yeni bir `eventId` ile tekrar gelince, tek odalı bir otelde **2 boş oda** göründü, çünkü telafi "boş oda sayısını 1 artır" diyordu. Telafiyi "bu rezervasyonun blokesini kaldır" şeklinde yazmak onu idempotent yaptı: kaç kez gelirse gelsin sonuç aynı kaldı.
- Saga, işlemleri birbirinden yalıtmıyor (isolation yok). Alice'in ödemesi sürerken gelen Bob "oda dolu" diye reddedildi; ardından Alice'in ödemesi başarısız olunca oda **boş kaldı**. Odanın `HELD` durumunu bir **semantic lock** olarak kullanıp Bob'u reddetmek yerine bekletmek bunu çözdü.
- "Bu rezervasyon şu an hangi adımda?" sorusunun tek bir cevap yeri yok; cevabı bulmak için üç servisin logunu birleştirmem gerekti.
- [Detaylar ve ölçümler →](07-hotel-booking/README.md)

### 08 · Trip Booking

**Problem:** Aynı çok adımlı rezervasyon, akışı tek bir yerden yöneten bir orkestratörle nasıl çalışır?

- Bu kez akışı bir orkestratör yönetiyor: servisler yalnızca kendilerine gelen komutu işleyip cevap veriyor, adımların sırası ve saga'nın durumu tek bir yerde tutuluyor. Koreografide üç servise dağılan "şu an hangi adımda?" sorusunun cevabı burada tek bir tablo satırı.
- Araç bulunamayınca daha önce ayrılan otel ve uçuş **ters sırayla** iptal ediliyor.
- Orkestratör çöküp yeniden başlasa da saga kaldığı yerden devam ediyor, çünkü saga'nın durumu veritabanında, servislerin cevapları Kafka'da, gönderilecek komutlar outbox'ta bekliyor.
- Zaman aşımı "işlem olmadı" değil, **"ne olduğunu bilmiyorum"** demek. Cevap vermeyen oteli "oda ayırmadı" saymak, otelde sahipsiz bir rezervasyon bıraktı. Cevap vermeyen servise de iptal komutu göndermek sorunu çözdü.
- Geri alınamayan bir adım (pivot) varsa, ondan önceki adımlar telafi edilebilir, ondan sonraki adımlar ise başarana kadar tekrar denenebilir olmalı.
- [Detaylar ve koreografi ile karşılaştırma →](08-trip-booking/README.md)

### 09 · Checkout Service

**Problem:** Ödeme sağlayıcısı (PSP) yavaşladığında ya da cevap vermediğinde servis ne yapmalı?

- Zaman aşımı olmayan bir PSP çağrısı 15 saniye cevapsız kalınca, servisin 10 thread'inin hepsi bu çağrıyı beklemeye başladı. Ödemeyle hiç ilgisi olmayan `/ping` isteği bile cevap alamadı.
- Zaman aşımı eklemek servisi kurtardı, ama ödemenin sonucunu belirsiz bıraktı: PSP parayı çekmiş de olabilir, çekmemiş de. Servis bu durumda müşteriye `504 UNKNOWN` dönüyor.
- Cevabı kaybolan ödemeyi körü körüne tekrar denemek müşteriden parayı **2 kez** çekti. Tekrar deneme döngüsünün dışında bir kez üretilen ve her denemede aynı kalan bir `Idempotency-Key` kullanınca para yalnızca 1 kez çekildi.
- Kapasitesi 10 eşzamanlı istek olan bir PSP'ye 50 müşteri aynı anda geldiğinde, sabit aralıklarla tekrar deneme toplam **320 istek** gönderdi ve 10 müşteri ödeme yapamadı. Aralığı her denemede katlayan ve rastgelelik ekleyen bekleme (exponential backoff + jitter) 217 istekle 50 müşterinin hepsini geçirdi; bedeli işlemin daha uzun sürmesi.
- Circuit breaker, art arda 5 hatadan sonra PSP'yi çağırmayı bıraktı. Cevap süresi ~500 ms'den ~5 ms'ye düştü ve müşteriye belirsiz bir hata yerine kesin bir **`NOT_CHARGED`** (para çekilmedi) cevabı verilebildi. Bulkhead ise PSP'yi bekleyen thread sayısını, zaman aşımı olmasa bile 5'te sınırladı; kalan thread'ler diğer işlere açık kaldı.
- Ödeme kaydı PSP çağrılmadan önce veritabanına yazılıyor. Bir mutabakat job'ı sonucu bilinmeyen (`UNKNOWN`) ödemeleri PSP'ye sorup `PAID` ya da `NOT_CHARGED` olarak kapatıyor ve bunu parayı tekrar çekmeden yapıyor.
- [Detaylar ve ölçümler →](09-checkout-service/README.md)

### 10 · Trip Tracing

**Problem:** Bir seyahat yavaşladığında ya da geri döndüğünde, kodu okumadan yalnızca trace, log ve metriklerle ne olduğunu bulabilir miyim?

- Seyahat saga'sına OpenTelemetry ekleyince tek bir seyahat **9 ayrı trace**'e bölündü. Trace kimliği Kafka mesajının header'ında taşınıyordu, ama outbox mesajı müşterinin isteği bittikten sonra başka bir thread'de gönderdiği için bağlam kayboluyordu. Trace bağlamını (`traceparent`) outbox satırına yazıp publisher'ın mesajı gönderirken bu bağlamdan devam etmesi, seyahati tek bir trace'te topladı.
- Jaeger'da her span birkaç milisaniye sürüyordu, ama seyahatin tamamı ~1 saniyeydi. Zamanın çoğu (~680 ms) işte değil, mesajların outbox'ta publisher'ın bir sonraki turunu beklemesinde geçiyordu. Publisher'ın çalışma aralığını 100 ms'den 10 ms'ye indirmek seyahati ~0,4 saniyeye düşürdü.
- Her log satırına `traceId` ve `sagaId` ekledim. traceId ile arama 5 log satırı getirdi, sagaId ile arama 10. Aradaki fark, timeout ve telafi adımlarının ayrı trace'lerde çalışmasından geliyor: bir saga birden fazla trace'ten oluşabiliyor. Bütün hikâye için sagaId, tek bir adımın zaman çizelgesi için traceId kullanılmalı.
- Saga süresi, telafi oranı, timeout sayısı ve consumer gecikmesi (lag) için Prometheus ve Grafana ile bir pano kurdum. Geri dönen sagalar daha az adım atmasına rağmen, telafi mesajları yüzünden ~0,35 saniye daha uzun sürüyor. Bu sırada, Türkçe locale yüzünden metrik etiketine `failed` yerine `faıled` yazan bir hata da buldum.
- [Detaylar ve ölçümler →](10-trip-tracing/README.md)

### 11 · Food Ordering (bitirme)

**Problem:** Herhangi bir servis ya da Kafka herhangi bir anda çökse bile müşteriden iki kez para çekilmediğini ve hiçbir siparişin yarıda kalmadığını gösterebilir miyim?

- Sistem beş servisten oluşuyor: order, payment, restaurant, courier ve notification. Her birinin kendi veritabanı var. Sipariş akışını order servisi bir orkestratör olarak yönetiyor; bildirimler ise koreografiyle, order'ın yayınladığı olayları dinleyerek gönderiliyor. Projede transactional outbox, inbox (anahtar: `tür:siparişId`), şartlı UPDATE, bankaya ve istemciden gelen idempotency anahtarları, DLT, restoranın menüsünün order'daki kopyası ve outbox üzerinden taşınan tracing kullanılıyor.
- Bir isteğin tekrarlanabileceği beş yer saydım: istemcinin tekrar denemesi, outbox relay'inin tekrar göndermesi, Kafka'nın tekrar teslim etmesi, bankaya yapılan tekrar çağrı ve çöküş sonrası kurtarma işi. Her birine ayrı bir idempotency mekanizması koydum. Banka çağrısının ortasında payment servisini öldüren testte, bankaya giden anahtar rastgele üretilince aynı sipariş için **2 bloke** oluştu; anahtarı siparişten türetince (`authorize-<siparişId>`) 1 bloke.
- "Önce bu anahtar var mı diye bak, yoksa yaz" yaklaşımı eşzamanlı isteklerde işe yaramıyor, çünkü iki istek de aynı anda "yok" görüyor. Veritabanında benzersizlik kısıtı yokken, aynı anahtarla aynı anda gönderilen iki sipariş isteği ilk denemede **2 sipariş** oluşturdu. Asıl korumayı veritabanının benzersizlik kısıtı sağlıyor.
- Sistem testleri servisleri gerçek Docker container'larında çalıştırıyor ve `docker kill` ile gerçekten öldürüyor. Kaos testinde 24 sipariş akarken servisler ve Kafka rastgele anlarda 6 kez öldürülüyor. Bütün rastgele kararlar tek bir seed'den üretildiği için hatalı bir çalıştırma aynı planla tekrarlanabiliyor. Test sonunda dış bir denetçi beş veritabanını ayrı ayrı okuyup yedi tutarlılık kuralını (D1–D7) kontrol ediyor.
- Kaos testinin bulduğu hata kodda değil, Kafka ayarındaydı. SIGKILL ile ölen restoran consumer'ını Kafka 45 saniye bekledi, yeniden başlayan restoran partition'larını ancak ~80 saniye sonra alabildi ve bu arada 90 saniyelik restoran onay süresi doldu. Ders: saga'daki zaman aşımları, altyapının çöküşten toparlanma süresinden uzun olmalı.
- [Detaylar, ADR'ler ve blog yazısı →](11-food-ordering/README.md)
