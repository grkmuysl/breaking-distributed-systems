# 07 · Hotel Booking (choreography saga)

Bir otel rezervasyonu üç servise yayılıyor: `booking`, `room-inventory`, `payment`. Üçünün verisini tek transaction'da değiştiremediğim için iş, her biri kendi yerel transaction'ı olan adımlara bölünüyor (**saga**). Merkezi bir koordinatör yok: her servis olay dinliyor, işini yapıyor, yeni olay yayınlıyor (**choreography**). Bir adım başarısız olursa rollback yok; önceki adımlar **telafi** (compensation) ile geri alınıyor.

Servisler arasındaki mesajlar transactional outbox ile gönderiliyor (olay, iş verisiyle aynı transaction'da bir tabloya yazılıp sonra Kafka'ya taşınıyor) ve inbox ile alınıyor (işlenen olayın ID'si kaydedilip tekrar gelen olay atlanıyor).

**Konular:** saga, choreography, telafi, idempotent telafi, semantic lock, izlenebilirlik

> **Sadeleştirme:** Üç servis tek uygulamada, üç ayrı pakette. Birbirlerinin repository'sini kullanmıyorlar, sadece olaylarla konuşuyorlar. Outbox ve inbox tabloları ortak; gerçekte her servisin kendi veritabanı ve kendi tabloları olurdu.

## Çalıştırma

Docker açık olmalı; container'ları Testcontainers kendisi başlatıyor.

```bash
./mvnw test                          # hepsi
./mvnw test -Dtest=LastRoomTest      # tek bir sınıf
```

## Yapı

```
src/main/java/com/gorkemuysal/hotel
├── booking      ← rezervasyon (PENDING → CONFIRMED / REJECTED), POST ve GET /bookings
├── room         ← oda sayısı, room_reservations (HELD / CONFIRMED / RELEASED / WAITING)
├── payment      ← ödeme; 1000 üstü tutarlar deney için reddediliyor
└── messaging    ← ortak: SagaEvent, outbox + publisher, inbox, Messaging
```

Her servis aynı kalıpta, üçü de **tek yerel transaction'da**:

```java
if (!messaging.firstTime(SERVICE, event)) return;            // inbox
... asıl iş ...                                              // yerel veri
messaging.publish(SERVICE, event.next(ROOM_RESERVED));       // outbox
```

Servis commit'ten önce çökerse üç yazma birden geri alınır ve mesaj tekrar geldiğinde iş baştan yapılır. Commit'ten sonra çökerse, tekrar gelen mesajı inbox fark edip atlar. İki durumda da oda sayısı yalnızca bir kez düşer.

## Akış

| Olay | Yayınlayan | Dinleyen ve yaptığı |
|---|---|---|
| `BOOKING_REQUESTED` | booking | room: odayı ayırır |
| `ROOM_RESERVED` | room | payment: ödemeyi alır |
| `ROOM_UNAVAILABLE` | room | booking: `REJECTED` |
| `PAYMENT_COMPLETED` | payment | booking: `CONFIRMED`; room: blokeyi kesinleştirir |
| `PAYMENT_REJECTED` | payment | room: odayı geri verir (**telafi**); booking: `REJECTED` |
| `BOOKING_CONFIRMED` | booking | (şimdilik kimse) |

Her şeyin yolunda gittiği akış 0,5–0,7 saniyede tamamlandı. Outbox 100 ms'de bir tarandığı için her adım bir polling gecikmesi ekliyor. Endpoint bu yüzden `202 Accepted` dönüyor: istek alındı, ama sonuç henüz belli değil.

## 1. Telafi: neyi geri almak gerekir?

**Sadece tamamlanmış adımlar telafi edilir.**

| Nerede başarısız oldu? | Öncesinde ne tamamlandı? | Telafi |
|---|---|---|
| Oda yok | hiçbir şey | gerekmiyor; ödeme hiç başlamıyor |
| Ödeme reddedildi | oda ayrıldı | odayı geri ver |

Adımların sırası da buna göre seçildi: geri alınması en zahmetli adım olan para çekme en sonda.

İlk sürümde oda yokken room servisi hiçbir olay yayınlamıyordu ve rezervasyon sonsuza kadar `PENDING` kalıyordu. **Başarısızlık da bir olaydır**: her adım sonunda ya "yaptım" ya da "yapamadım" demeli, yoksa saga'nın geri kalanı ne olduğunu hiç öğrenemez.

## 2. Telafi iki kez çalışırsa

Tek odalı bir otelde, telafi çalıştıktan sonra aynı telafi olayını bir kez daha gönderdim. Yol haritasındaki "servis çöktü" senaryosunu process'i öldürerek değil, olayı yeniden yayınlayarak test ettim; çöküşün sonucu da zaten olayın tekrar gelmesi.

| Tekrar gelen telafi yeni bir `eventId` taşıyorsa | Oda sayısı |
|---|---|
| Sadece inbox | **2** ❌ (var olmayan bir oda ortaya çıktı) |
| Inbox + rezervasyon kaydı | **1** ✅ |

Inbox aynı `eventId` ile gelen tekrarı yakalıyor, ama olay yeni bir ID ile yeniden yayınlanırsa onu yeni bir olay sanıyor; çünkü inbox iş olayını değil, mesajı tanıyor. Asıl sorun telafinin kendisi: "boş oda sayısını 1 artır" (`available + 1`) idempotent değil, iki kez çalışınca iki oda ekliyor. "**Bu rezervasyonun** blokesini kaldır" ise idempotent, kaç kez çalışırsa çalışsın sonuç aynı:

```sql
UPDATE room_reservations SET status = 'RELEASED'
WHERE booking_id = :bookingId AND status = 'HELD'     -- 0 satır = zaten geri verilmiş, dokunma
```

Aynı kontrol, odası hiç ayrılmamış bir rezervasyon için gelen telafiyi de etkisiz kılıyor.

## 3. Son oda ve semantic lock

Otelde tek oda var. Alice odayı ayırdı ve ödemesi sürüyor (testte 2 sn); tam o sırada Bob da aynı odayı istiyor.

| Alice'in ödemesi | Bob: semantic lock yok | Bob: semantic lock var |
|---|---|---|
| Reddedildi | `REJECTED`, oda **boş kaldı** ❌ | `CONFIRMED` ✅ |
| Alındı | `REJECTED` ✅ | `REJECTED` ✅ |

Saga **isolation sağlamıyor**: Bob, Alice'in henüz kesinleşmemiş ara durumunu gördü ve ona göre karar verildi. Oysa oda sayısı 0 iken iki farklı durum olabilir: oda *kesin olarak dolu* ya da *şimdilik tutuluyor*. Bu ikisini rezervasyon satırındaki bir durum alanıyla ayırdım. Oda tutuluyorsa Bob reddedilmiyor, sıraya alınıyor:

```
Alice: HELD     Bob: WAITING
   ├─ PAYMENT_REJECTED  → Alice: RELEASED  → Bob: HELD, ödemeye geçer
   └─ PAYMENT_COMPLETED → Alice: CONFIRMED → Bob: ROOM_UNAVAILABLE
```

| | `SELECT ... FOR UPDATE` | Semantic lock (`HELD`) |
|---|---|---|
| **Süre** | Tek transaction, milisaniyeler | Ödeme adımı boyunca, saniyeler |
| **Kim tutuyor?** | Veritabanı | Uygulamanın durum alanı |
| **Ne için?** | Bob bekleme listesine yazılırken Alice'in sonucunun araya girmesini önlemek | Başkalarına "bu oda henüz kesinleşmedi" demek |

**Bedeli ve eksiği:** Bob cevabını daha geç alıyor. Ödeme servisi hiç cevap vermezse Alice `HELD`, Bob `WAITING` durumunda sonsuza kadar kalır; bunun için bir zaman aşımı gerekiyor. Bu projede yok, bir sonraki projede (08 · Trip Booking) ele aldım.

## 4. Zorluk notu: bu rezervasyon şu an hangi adımda?

Bob beklerken logda görünen tek şey (okunaklı olsun diye `bookingId` yerine isim yazdım):

```
27.714  [booking]        bob → BOOKING_REQUESTED
                         ... 2 saniye sessizlik ...
29.836  [room-inventory] bob → ROOM_RESERVED
```

- `GET /bookings/{id}` yalnızca `PENDING` diyor; odanın mı yoksa ödemenin mi beklendiği belli değil.
- Bob'un `WAITING` olduğunu hiçbir log söylemiyor; room servisinin tablosuna bakmak gerekiyor.
- Bütün yolculuğu görmek için **üç servisin de** logunu okuyup birleştirmek gerekti. Burada `grep` yetti, çünkü üç servis tek uygulamada; gerçekte üç ayrı log olurdu ve onları `bookingId` ile eşleştirmek gerekirdi.
- Akışın kendisi de hiçbir dosyada bütün halinde yazmıyor. Yukarıdaki olay tablosunu üç servisin `switch`'lerini okuyarak çıkardım.

Choreography'nin artısı, servislerin birbirini tanımaması. Eksisi, "şu an ne oluyor?" sorusunun cevabının tek bir yerde olmaması. Bir sonraki projede (08 · Trip Booking) aynı tür bir işi orkestratörle yapıp iki yaklaşımı karşılaştırdım.

## Yol üstünde öğrendiklerim (tuzaklar)

- **Her servisin ayrı bir `groupId`'si olmalı.** Üç servis de aynı topic'i dinliyor; aynı consumer group'ta olsalardı her olay yalnızca birine giderdi.
- **Ortak inbox tablosunda anahtar `servis:eventId`.** Anahtar yalnızca `eventId` olsaydı, bir servisin işlediği olayı diğer servis "tekrar" sanıp atlardı.
- **`Propagation.MANDATORY`.** Outbox ve inbox metotları, açık bir transaction yoksa hata veriyor. Böylece iş verisinden ayrı commit edilmeleri yanlışlıkla bile mümkün olmuyor.
- **Olay, sonraki servisin ihtiyaç duyduğu bilgiyi taşımalı.** Payment servisi booking'in tablosunu okuyamadığı için tutar olayın içinde geliyor. Room servisi de bekleyen Bob'un saga'sını sonradan sürdürebilmek için bu bilgiyi saklıyor.
