# 06 · Loyalty Points

Bir `order-service`'in yayınladığı `OrderPaid` olayını dinleyip kullanıcıya puan ekleyen bir `loyalty-service`, ve puan harcamak için bir HTTP endpoint'i. Mesajı kaybetmeyen yöntemler (outbox, önce işleyip sonra commit etmek) at-least-once çalışır, yani aynı mesajın birden fazla gelmesi kaçınılmazdır. Bu yüzden burada amaç **exactly-once teslimat değil, exactly-once etki**: aynı mesaj ya da istek kaç kez gelirse gelsin, sonuç yalnızca bir kez işlenmiş gibi olmalı.

Order-service'i ayrıca yazmadım; testler `KafkaTemplate` ile doğrudan `OrderPaid` olayı gönderiyor. Testlerin hepsi Testcontainers ile gerçek Postgres 17 ve Kafka 4.3 üzerinde çalışıyor.

**Konular:** idempotent consumer, inbox, doğal idempotency (iş anahtarı), Idempotency-Key, eşzamanlı istekler, poison message, retry, dead letter topic

## Çalıştırma

Docker açık olmalı; container'ları Testcontainers kendisi başlatıyor.

```bash
./mvnw test                                  # hepsi
./mvnw test -Dtest=InboxConsumerTest         # tek bir sınıf
```

Davranışlar property'lerle seçiliyor:

| Property | Değerler | Varsayılan |
|---|---|---|
| `loyalty.awarder` | `naive`, `inbox`, `ledger` | `inbox` |
| `loyalty.idempotency` | `check-then-act`, `claim-first` | `claim-first` |
| `loyalty.kafka.error-handling` | `spring-default`, `retry-forever`, `dlt` | `dlt` |

## Yapı

```
src/main/java/com/gorkemuysal/loyalty
├── OrderPaid.java                      ← "eventId,orderId,userId"; eventId'yi producer üretiyor
├── OrderPaidListener.java              ← @KafkaListener, stratejiyi loyalty.awarder ile seçiyor
├── LoyaltyAccount(.Repository).java    ← puan bakiyesi; atomik addPoints / spend
├── KafkaTopics.java                    ← order-paid + order-paid-dlt
├── KafkaErrorHandlingConfig.java       ← 3 hata yönetimi stratejisi
├── MalformedEventException.java        ← "bu mesaj asla işlenemez"
├── CrashSimulator.java                 ← DB commit'ten sonra, offset commit'ten önce çökme
├── award
│   ├── NaivePointsAwarder              ← points = points + 10
│   ├── InboxPointsAwarder              ← processed_messages + puan, aynı transaction
│   └── LedgerPointsAwarder             ← UNIQUE(order_id) ledger, bakiye = SUM
├── inbox                               ← processed_messages tablosu
├── ledger                              ← points_ledger tablosu
└── redemption
    ├── RedemptionController            ← POST /users/{id}/redemptions + Idempotency-Key
    ├── PointsSpender                   ← asıl iş: puanı düş, yanıtı hazırla
    ├── CheckThenActRedemptionService   ← naif: önce bak, sonra işle, sonra kaydet
    └── ClaimFirstRedemptionService     ← key'i önce sahiplen, hepsi tek transaction
```

## 1. Naif consumer: puan iki kez eklendi

```
1. Mesaj geldi → UPDATE points = points + 10 → DB COMMIT     (puan 10)
2. ── çökme ── offset commit edilmedi
3. Kafka mesajı işlenmemiş sayar → aynı mesaj tekrar gelir
4. UPDATE points = points + 10 → DB COMMIT                   (puan 20)
```

Çöküşü, listener'ın veritabanı commit'inden sonra exception fırlatmasıyla taklit ettim; Spring Kafka'nın error handler'ı bu durumda mesajı yeniden teslim ediyor. Sonuç, consumer'ın ölüp son commit edilen offset'ten devam etmesiyle aynı. Tek bir sipariş için **20 puan** verildi. Sorun, `points + 10` işleminin idempotent olmaması: aynı işlem iki kez çalışınca sonuç değişiyor.

## 2. Inbox ve ledger

**Inbox:** İşlenen her mesajın ID'si, primary key'i `message_id` olan bir `processed_messages` tablosuna yazılıyor. Bu yazma ile puan güncellemesi **aynı transaction'da** yapılıyor:

```sql
INSERT INTO processed_messages (message_id, processed_at) VALUES (:id, now())
ON CONFLICT (message_id) DO NOTHING      -- 0 satır = daha önce işlenmiş → atla
```

**Ledger (doğal idempotency):** Ayrı bir tablo yok, işlemin kendisi tekrar edilemez hale getiriliyor. Her sipariş için tek bir puan kaydı yazılıyor ve `UNIQUE(order_id)` kısıtı ikinci kaydı engelliyor. Kullanıcının bakiyesi, kayıtların toplamı (`SUM(points)`) olarak hesaplanıyor.

| Senaryo | Naif | Inbox | Ledger |
|---|---|---|---|
| Consumer DB commit'ten sonra çöktü, mesaj tekrar geldi | **20** ❌ | 10 ✅ | 10 ✅ |
| Aynı olay 3 kez yayınlandı | | 10 ✅ | 10 ✅ |
| **Aynı sipariş, yeni `eventId` ile tekrar yayınlandı** | | **20** ❌ | 10 ✅ |
| 3 farklı sipariş | | | 30 ✅ |

Inbox "bu **mesajı** daha önce gördüm mü?" diye soruyor, ledger ise "bu **sipariş** için daha önce puan verdim mi?" diye. Order-service tekrar denerken yeni bir UUID üretirse ya da olay elle yeniden yayınlanırsa, inbox bunu yeni bir mesaj sanıyor.

| | Inbox | Ledger |
|---|---|---|
| **Neyi tekrar sayıyor?** | Aynı mesaj ID'sini | Aynı iş olayını |
| **Genellik** | Her mesaj tipinde aynı kod; yan etkili işlerde (e-posta, HTTP çağrısı) tek seçenek | Her işlem için doğal bir iş anahtarı gerekiyor |
| **Ek tablo** | Var; yalnızca teknik bir tablo, büyüyor ve temizlenmesi gerekiyor | Yok; kayıt zaten iş verisi |
| **Bakiye** | Tek satır okuma | `SUM` ile hesaplanıyor; kayıtlar çoğalınca ara toplam (snapshot) gerekir |
| **Producer'a güven** | Retry'da aynı ID'yi göndermesine bağlı | ID üretimi önemli değil |

Doğal bir iş anahtarı varsa (sipariş, ödeme ya da fatura numarası gibi) işlemin kendisini o anahtarla idempotent yapmak daha sağlam. Inbox ise iş anahtarı olmayan ya da yan etkisi olan mesajlar için genel bir güvenlik ağı.

**Tasarım kararları:**

- **İkisi aynı transaction'da olmak zorunda.** Puan commit olup inbox satırı yazılmazsa, tekrar gelen mesaj yeniden işlenir. Inbox satırı commit olup puan yazılmazsa puan **kaybolur**: mesaj "işlendi" görünür ama hiçbir etkisi olmamıştır.
- **Önce inbox, sonra puan.** Rebalance sırasında aynı mesaj iki consumer'a aynı anda düşerse, ikincinin `INSERT`'i birincinin commit'ini bekler ve 0 satır döner. Primary key burada bir kilit gibi çalışıyor.
- **Neden exception yakalamak yerine `ON CONFLICT DO NOTHING`?** Postgres'te bir SQL hatası transaction'ı bozuyor (`current transaction is aborted`); hatayı yakalasan bile aynı transaction'da devam edemezsin. `ON CONFLICT` da aynı primary key'e dayanıyor, tek farkı ihlali hata yerine "0 satır" olarak bildirmesi.

## 3. HTTP: Idempotency-Key

```
POST /users/{userId}/redemptions
Idempotency-Key: 3f1c…            ← istemci üretiyor
{"points": 30}
```

Senaryo: mobil uygulama isteği gönderdi, yanıt gelmeden ağ koptu; istemci işlemin olup olmadığını bilmiyor ve aynı key ile tekrar deniyor. Testlerde işi 300 ms yavaşlatıp (`processing-delay-ms`) gerçek HTTP istekleri gönderdim.

| Yöntem | Sırayla retry | **Aynı anda 2 istek** |
|---|---|---|
| **Check-then-act**: önce bu key için kayıtlı bir yanıt var mı diye bak, yoksa işle ve yanıtı kaydet | ✅ aynı yanıt | ❌ iki farklı `redemptionId`, **60 puan** düştü |
| **Claim-first**: key'i önce `INSERT` et, sonra işle ve yanıtı yaz; hepsi tek transaction'da | ✅ aynı yanıt | ✅ ikisi de **aynı yanıtı** aldı, 30 puan düştü (toplam 324 ms) |

```
check-then-act: 201 {"redemptionId":"723f…","remainingPoints":40}
check-then-act: 201 {"redemptionId":"976e…","remainingPoints":70}

claim-first:    201 {"redemptionId":"2dd7…","remainingPoints":70}
claim-first:    201 {"redemptionId":"2dd7…","remainingPoints":70}
```

Check-then-act'teki sorun, klasik "önce kontrol et, sonra yaz" yarışı: aynı anda gelen iki istek de kontrolde kayıt bulamıyor ve ikisi de işi yapıyor. Claim-first'te ise ikinci isteğin `INSERT`'i birincinin commit'ini bekliyor, ardından 0 satır dönünce birincinin kaydettiği yanıtı okuyup aynen döndürüyor:

```
A: INSERT key ✓ → puan düş (300 ms) → yanıtı yaz → COMMIT
B: INSERT key ⏳ A'nın commit'ini bekliyor … → 0 satır → A'nın yanıtını döndür
```

- **Aynı key farklı bir gövdeyle gelirse 422 dönüyor.** Bu durumda eski yanıtı döndürmek de, sessizce yeni bir işlem yapmak da yanlış olurdu.
- **Hata yanıtı da saklanıyor.** Yetersiz puanla gelen istek 409 aldı; puan sonradan yüklense bile aynı key ile yapılan tekrar deneme yine 409 alıyor. Kural basit: aynı key her zaman aynı yanıtı alır, yeni bir deneme için yeni bir key gerekir.
- **Beklenmeyen bir exception (500)** transaction'ı geri alıyor ve key kaydı da onunla gidiyor, yani istemci aynı key ile tekrar deneyebilir.
- **Sınırı:** İş aynı veritabanında yapıldığı için tek bir transaction yeterli. İş başka bir servise HTTP çağrısı içerseydi transaction'ı o kadar uzun açık tutmazdım. Bunun yerine key `IN_PROGRESS` durumuyla ayrı bir transaction'da commit edilir ve aynı key ile gelen ikinci istek beklemek yerine `409 Conflict` alır (Stripe'ın yaklaşımı).

## 4. Poison message ve dead letter topic

Her senaryoda aynı partition'a önce bozuk bir mesaj (`this-is-not-an-order-event`), ardından düzgün bir mesaj gönderdim:

| Hata yönetimi | Zehirli mesaj | Arkadaki düzgün mesaj |
|---|---|---|
| **retry-forever** (sınırsız retry) | 4 sn'de 8, 8 sn'de 16 deneme yapıldı ve hiç vazgeçilmedi | **Hiç işlenmedi** ❌ |
| **Spring varsayılanı** | 10 deneme, sonra **atlandı**, geriye sadece bir ERROR logu kaldı | İşlendi, ama zehirli mesaj **kayboldu** ❌ |
| **Sınırlı retry + DLT** | 1 denemeden sonra `order-paid-dlt` topic'ine gönderildi; hata sebebi ve orijinal offset header'da | İşlendi ✅ |

**Okuma:**

- **Yol haritası "consumer sonsuza kadar takılır" diyordu, ama Spring Kafka'nın varsayılan davranışı bu değil.** Spring 10 denemeden sonra mesajı atlıyor: consumer takılmıyor, ama mesaj sessizce kayboluyor. Sonsuza kadar takılma, "hiçbir mesajı kaybetmeyelim" diye sınırsız retry açılınca ortaya çıkıyor. İki uç da kötü.
- **Partition sıralı bir kuyruk.** İşlenemeyen bir mesaj arkasındaki bütün mesajları da bekletiyor (head-of-line blocking). Bu, Kafka'nın sırayı partition başına garanti etmesinin bedeli.
- **İki tür hata var.** Geçici hatalar (veritabanına anlık erişilememesi, timeout) tekrar denemeyle düzelir; bunlar için 500 ms aralıkla 3 retry yapılıyor. Kalıcı hatalar (bozuk format) tekrar denemeyle düzelmez; bunlar `addNotRetryableExceptions(MalformedEventException.class)` ile hiç denenmeden doğrudan DLT'ye gidiyor. Geçici hata testinde mesaj 2 kez geldi ve inbox tekrarı fark edip atladı.
- **DLT mesajı kaybetmiyor, kenara koyuyor:** hattı açarken mesajı ve neden işlenemediğini saklıyor.

## Yol üstünde öğrendiklerim (tuzaklar)

- **`@Modifying` sorgusu transaction dışında çağrılamıyor.** Check-then-act'te yanıtı kaydeden sorgu ilk denemede 500 döndü; repository metoduna `@Transactional` gerekti.
- **Bir test eşiği zamanlamaya fazla güveniyordu.** "5 sn içinde 10'dan fazla deneme" beklentisinin tutacağını sanmıştım, ama her retry offset'i geri sarıp (seek) yeniden poll ettiği için ~500 ms sürüyor. Testi "deneme sayısı hâlâ artıyor mu?" sorusuyla yazmak daha sağlam oldu.
- **Spring'in `Map<String, Bean>` enjeksiyonu** strateji seçmeyi kolaylaştırdı: aynı arayüzü uygulayan bütün bean'ler adlarıyla birlikte geliyor, bu yüzden yeni bir strateji eklemek listener'a dokunmayı gerektirmedi.

## Kendini test et

**Inbox tablosu ne zaman temizlenebilir?**

Mesaj işlendikten hemen sonra değil, çünkü inbox satırı tam olarak işlemden **sonra** gelecek tekrarları yakalamak için var. Satır silinirse sonradan gelen kopya yeni bir mesaj sanılır ve puan ikinci kez eklenir. Inbox, tekrarın gelebileceği süre dolduktan sonra temizlenebilir. Bu süreyi üç şey belirler: Kafka topic'inin saklama süresi (offset geri sarılırsa eski mesajlar yeniden okunur), producer'ın bir olayı yeniden yayınlayabileceği süre (örneğin outbox satırları 7 gün tutuluyorsa) ve DLT'deki mesajların tekrar yayınlanma ihtimali. Pratikte bunların en uzunundan biraz daha uzun bir süre seçilir, örneğin 30 gün. Ledger yaklaşımında böyle bir soru yok, çünkü kayıt iş verisinin kendisi ve kalıcı.

**Message ID'yi kim üretmeli, producer mı consumer mı?**

**Producer** üretmeli: olay oluşurken **bir kez** üretilmeli ve her tekrar denemede aynı ID gönderilmeli. Ledger testinde görüldüğü gibi, producer tekrar denerken yeni bir UUID üretirse inbox tekrarı yakalayamıyor. Outbox bunu kendiliğinden sağlıyor, çünkü ID outbox satırında saklanıyor ve her gönderimde aynı kalıyor. Consumer ise ID üretemez: rastgele bir ID her teslimatta farklı olur, içeriğin hash'i de aynı içerikle gelen iki *gerçek* olayı birbirinden ayıramaz.

**DLT'ye düşen mesajla sonra ne yapılır?**

DLT bir çöp kutusu değil, bir iş listesi:

1. **Fark et:** DLT'ye mesaj düştüğünde bir alarm çalmalı. Kimse bakmıyorsa DLT, sessiz kaybın yavaş bir versiyonundan ibaret.
2. **İncele:** Header'daki hata sebebine bak ve sorunun bizim kodumuzda mı, gelen veride mi olduğunu bul.
3. **Karar ver:** Kod hatasıysa düzelt, deploy et ve mesajı ana topic'e **tekrar yayınla**. Veri hatasıysa producer'ın düzeltilmesini sağla; mesajı düzeltip yayınla ya da bilinçli olarak vazgeç ve bunu kayıt altına al.
4. Tekrar yayınlamayı güvenli yapan şey consumer'ın idempotent olması, çünkü mesajın etkisinin bir kısmı daha önce uygulanmış olabilir.

Kafka'da tek bir mesaj silinemiyor; DLT'deki kayıtlar topic'in saklama süresi dolunca gidiyor. Hangi mesajların çözüldüğü bilgisi, DLT'yi okuyan sürecin offset'inde ya da ayrı bir kayıtta tutulmalı.
