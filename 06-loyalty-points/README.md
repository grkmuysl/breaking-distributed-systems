# 06 · Loyalty Points

Bir `order-service`'in yayınladığı `OrderPaid` olayını dinleyip kullanıcıya puan ekleyen bir `loyalty-service`, ve puan harcamak için bir HTTP endpoint'i. P5'te outbox'ın at-least-once olduğunu, yani duplicate'in kaçınılmaz olduğunu görmüştüm. Burada amaç **exactly-once teslimat değil, exactly-once etki**: aynı mesaj ya da istek kaç kez gelirse gelsin, sonuç bir kez işlenmiş gibi olmalı.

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
    ├── CheckThenActRedemptionService   ← naif: bak → işle → kaydet
    └── ClaimFirstRedemptionService     ← key'i önce sahiplen, hepsi tek transaction
```

## 1. Naif consumer: puan iki kez eklendi

```
1. Mesaj geldi → UPDATE points = points + 10 → DB COMMIT     (puan 10)
2. ── çökme ── offset commit edilmedi
3. Kafka mesajı işlenmemiş sayar → aynı mesaj tekrar gelir
4. UPDATE points = points + 10 → DB COMMIT                   (puan 20)
```

Çökmeyi, listener DB commit'inden sonra exception fırlatarak taklit ettim; Spring Kafka'nın error handler'ı mesajı tekrar teslim ediyor. Bu, consumer'ın ölüp son commit edilen offset'ten devam etmesiyle aynı sonucu veriyor. Sonuç: tek sipariş için **20 puan**. Sorun `points + 10`'un idempotent olmaması: aynı işlem iki kez çalışınca sonuç değişiyor.

## 2. Inbox ve ledger

**Inbox:** `processed_messages(message_id PRIMARY KEY)`. Mesaj ID'si ve puan güncellemesi **aynı transaction'da**:

```sql
INSERT INTO processed_messages (message_id, processed_at) VALUES (:id, now())
ON CONFLICT (message_id) DO NOTHING      -- 0 satır = daha önce işlenmiş → atla
```

**Ledger (doğal idempotency):** ayrı tablo yok; işlemin kendisi tekrar edilemez. Her sipariş için bir kayıt, `UNIQUE(order_id)`, bakiye = `SUM(points)` (P2'deki ledger gibi).

| Senaryo | Naif | Inbox | Ledger |
|---|---|---|---|
| Consumer DB commit'ten sonra çöktü, mesaj tekrar geldi | **20** ❌ | 10 ✅ | 10 ✅ |
| Aynı olay 3 kez yayınlandı | | 10 ✅ | 10 ✅ |
| **Aynı sipariş, yeni `eventId` ile tekrar yayınlandı** | | **20** ❌ | 10 ✅ |
| 3 farklı sipariş | | | 30 ✅ |

Inbox "bu **mesajı** gördüm mü?" diye soruyor, ledger "bu **sipariş** için puan verdim mi?" diye. Order-service retry'da UUID'yi yeniden üretirse ya da olay elle tekrar yayınlanırsa, inbox için bu yeni bir mesaj.

| | Inbox | Ledger |
|---|---|---|
| **Neyi tekrar sayıyor?** | Aynı mesaj ID'sini | Aynı iş olayını |
| **Genellik** | Her mesaj tipinde aynı kod; yan etkili işlerde (e-posta, HTTP çağrısı) tek seçenek | Her işlem için doğal bir iş anahtarı gerekiyor |
| **Ek tablo** | Var; sadece teknik, büyüyor, temizlenmeli | Yok; kayıt zaten iş verisi |
| **Bakiye** | Tek satır okuma | `SUM`; büyüyünce snapshot gerekir |
| **Producer'a güven** | Retry'da aynı ID'yi göndermesine bağlı | ID üretimi önemli değil |

Doğal bir iş anahtarı varsa (sipariş, ödeme, fatura no) işlemin kendisini idempotent yapmak daha sağlam; inbox iş anahtarı olmayan ya da yan etkili mesajlar için genel bir güvenlik ağı.

**Tasarım kararları:**

- **Aynı transaction şart.** Puan commit olup inbox satırı yazılmazsa duplicate tekrar işlenir; inbox satırı commit olup puan yazılmazsa puan **kaybolur** (mesaj "işlendi" görünür ama etkisi yok).
- **Önce inbox, sonra puan.** Aynı mesaj iki consumer'a aynı anda düşerse (rebalance), ikincinin `INSERT`'i birincinin commit'ini bekleyip 0 döner. PK kilit gibi çalışıyor.
- **Neden exception yakalamak değil `ON CONFLICT DO NOTHING`?** Postgres'te bir SQL hatası transaction'ı bozuyor (`current transaction is aborted`); yakalasan bile aynı transaction'da devam edemezsin. Aynı PK'ya dayanıyor, sadece ihlali "0 satır" olarak alıyoruz.

## 3. HTTP: Idempotency-Key

```
POST /users/{userId}/redemptions
Idempotency-Key: 3f1c…            ← istemci üretiyor
{"points": 30}
```

Senaryo: mobil uygulama isteği gönderdi, yanıt gelmeden ağ koptu; istemci işlemin olup olmadığını bilmiyor ve aynı key ile tekrar deniyor. Testlerde işi 300 ms yavaşlatıp (`processing-delay-ms`) gerçek HTTP istekleri gönderdim.

| Yöntem | Sırayla retry | **Aynı anda 2 istek** |
|---|---|---|
| **Check-then-act**: kayıtlı yanıt var mı bak → yoksa işle → yanıtı kaydet | ✅ aynı yanıt | ❌ iki farklı `redemptionId`, **60 puan** düştü |
| **Claim-first**: key'i önce `INSERT` et, işle, yanıtı yaz; tek transaction | ✅ aynı yanıt | ✅ ikisi de **aynı yanıtı** aldı, 30 puan düştü (toplam 324 ms) |

```
check-then-act: 201 {"redemptionId":"723f…","remainingPoints":40}
check-then-act: 201 {"redemptionId":"976e…","remainingPoints":70}

claim-first:    201 {"redemptionId":"2dd7…","remainingPoints":70}
claim-first:    201 {"redemptionId":"2dd7…","remainingPoints":70}
```

Check-then-act, P1'deki overselling'in aynısı: iki istek de kontrolde kayıt bulamıyor, ikisi de işliyor. Claim-first'te ikinci isteğin `INSERT`'i birincinin commit'ini bekliyor, sonra 0 satır dönüp kayıtlı yanıtı okuyor:

```
A: INSERT key ✓ → puan düş (300 ms) → yanıtı yaz → COMMIT
B: INSERT key ⏳ A'nın commit'ini bekliyor … → 0 satır → A'nın yanıtını döndür
```

- **Aynı key + farklı gövde → 422.** Eski yanıtı döndürmek de, sessizce yeni işlem yapmak da yanlış olurdu.
- **Hata yanıtı da saklanıyor.** Yetersiz puanla gelen istek 409 aldı; puan sonradan yüklense bile aynı key ile retry yine 409. Aynı key = aynı yanıt; yeni deneme için yeni key.
- **Exception (500)** transaction'ı geri alıyor, key de gidiyor; retry yapılabilir.
- **Sınırı:** iş aynı veritabanında olduğu için tek transaction yeterli. İş başka bir servise HTTP çağrısı içerseydi transaction'ı o kadar uzun tutmazdım: key `IN_PROGRESS` olarak ayrı commit edilir, aynı key ile gelen ikinci istek beklemek yerine `409 Conflict` alır (Stripe'ın yaklaşımı).

## 4. Poison message ve dead letter topic

Her senaryoda önce bozuk bir mesaj (`this-is-not-an-order-event`), arkasından aynı partition'a düzgün bir mesaj:

| Hata yönetimi | Zehirli mesaj | Arkadaki düzgün mesaj |
|---|---|---|
| **retry-forever** (sınırsız retry) | 4 sn'de 8, 8 sn'de 16 deneme; vazgeçmiyor | **Hiç işlenmedi** ❌ |
| **Spring varsayılanı** | 10 deneme, sonra **atlandı**, geriye sadece bir ERROR logu kaldı | İşlendi, ama zehirli mesaj **kayboldu** ❌ |
| **Sınırlı retry + DLT** | 1 deneme, sonra `order-paid-dlt`'ye (hata sebebi ve orijinal offset header'da) | İşlendi ✅ |

**Okuma:**

- **Yol haritası "consumer sonsuza kadar takılır" diyordu; Spring Kafka'da varsayılan bu değil.** Spring 10 denemeden sonra mesajı atlıyor: consumer takılmıyor, mesaj sessizce kayboluyor. Sonsuz takılma "hiçbir mesajı kaybetmeyelim" diye sınırsız retry açınca çıkıyor. İki uç da kötü.
- **Partition sıralı bir kuyruk.** Geçilemeyen bir mesaj arkasındakileri de bekletiyor (head-of-line blocking): P3'teki "sıra partition başına garanti"nin bedeli.
- **İki tür hata var.** Geçici hatalar (DB anlık erişilemez, timeout) retry ile düzelir: 500 ms aralıkla 3 retry. Kalıcı hatalar (bozuk format) retry ile düzelmez: `addNotRetryableExceptions(MalformedEventException.class)` ile doğrudan DLT'ye. Geçici hata testinde mesaj 2 kez geldi ve inbox duplicate'i yuttu.
- **DLT mesajı kaybetmiyor, kenara koyuyor:** hattı açıyor ama mesajı ve neden işlenemediğini saklıyor.

## Yol üstünde öğrendiklerim (tuzaklar)

- **`@Modifying` sorgusu transaction dışında çağrılamıyor.** Check-then-act'te yanıtı kaydeden sorgu ilk denemede 500 döndü; repository metoduna `@Transactional` gerekti.
- **Bir test eşiği zamanlamaya fazla güveniyordu.** "5 sn'de 10'dan fazla deneme" beklentisi tuttu sanıldı ama her retry seek + yeniden poll ile ~500 ms sürüyor. Testi "deneme sayısı hâlâ artıyor mu?" diye yazmak daha sağlam oldu.
- **Spring'in `Map<String, Bean>` enjeksiyonu** strateji seçmeyi kolaylaştırdı: aynı arayüzün bütün bean'leri adlarıyla birlikte geliyor; yeni strateji eklemek listener'a dokunmayı gerektirmedi.

## Kendini test et

**Inbox tablosu ne zaman temizlenebilir?**

Mesaj işlendikten hemen sonra değil: inbox satırı tam da işlendikten **sonra** gelecek duplicate'leri yakalamak için var. Silinirse sonradan gelen kopya yeni sanılır ve puan ikinci kez eklenir. Duplicate'in gelebileceği pencere kapandıktan sonra temizlenebilir: Kafka topic retention'ı (offset geri sarılırsa eski mesajlar tekrar okunur), producer'ın tekrar yayınlama süresi (P5'teki outbox 7 gün tutuyordu) ve DLT'den tekrar yayınlama ihtimali. Pratikte bunların en uzunundan biraz uzun bir süre, örneğin 30 gün. Ledger yaklaşımında bu soru yok: kayıt iş verisi ve kalıcı.

**Message ID'yi kim üretmeli, producer mı consumer mı?**

**Producer**, olay oluşurken **bir kez**, ve retry'larda aynı ID ile. Ledger testinde görüldüğü gibi producer retry'da yeni UUID üretirse inbox duplicate'i yakalayamıyor; P5'teki outbox bunu kendiliğinden sağlıyor çünkü ID outbox satırında saklanıyor. Consumer ID üretemez: rastgele bir ID her teslimatta farklı olur, içeriğin hash'i ise aynı içerikle gelen iki *gerçek* olayı ayırt edemez.

**DLT'ye düşen mesajla sonra ne yapılır?**

DLT bir çöp kutusu değil, bir iş listesi:

1. **Fark et:** "DLT'de mesaj var" alarmı. Kimse bakmıyorsa DLT, sessiz kaybın yavaş bir versiyonu.
2. **İncele:** header'daki sebebe bak. Bizim kodumuz mu, gelen veri mi?
3. **Karar ver:** kod hatasıysa düzelt, deploy et, mesajı ana topic'e **tekrar yayınla**; veri hatasıysa producer'ı düzelttir, mesajı düzeltip yayınla ya da bilinçli olarak vazgeçip kayıt altına al.
4. Tekrar yayınlamayı güvenli yapan şey consumer'ın idempotent olması: mesajın bir kısmı daha önce işlenmiş olabilir.

Kafka'da tek bir mesaj silinemiyor; DLT'deki kayıtlar topic retention'ı dolunca gidiyor. "Hangileri çözüldü?" bilgisi DLT'yi okuyan sürecin offset'inde ya da ayrı bir kayıtta tutulmalı.
