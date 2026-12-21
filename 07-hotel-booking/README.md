# 07 · Hotel Booking (choreography saga)

Bir otel rezervasyonu üç servise yayılıyor: `booking`, `room-inventory`, `payment`. Üçünün verisini tek transaction'da değiştiremediğim için iş, her biri kendi yerel transaction'ı olan adımlara bölünüyor (**saga**). Merkezi bir koordinatör yok: her servis olay dinliyor, işini yapıyor, yeni olay yayınlıyor (**choreography**). Bir adım başarısız olursa rollback yok; önceki adımlar **telafi** (compensation) ile geri alınıyor.

Servisler arasındaki mesajlaşma P5'teki outbox ve P6'daki inbox üzerine kurulu.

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

Servis commit'ten önce çökerse üçü birden geri alınır ve mesaj tekrar gelince iş baştan yapılır; commit'ten sonra çökerse inbox tekrarı atlar. İki durumda da oda bir kez düşer.

## Akış

| Olay | Yayınlayan | Dinleyen ve yaptığı |
|---|---|---|
| `BOOKING_REQUESTED` | booking | room: odayı ayırır |
| `ROOM_RESERVED` | room | payment: ödemeyi alır |
| `ROOM_UNAVAILABLE` | room | booking: `REJECTED` |
| `PAYMENT_COMPLETED` | payment | booking: `CONFIRMED`; room: blokeyi kesinleştirir |
| `PAYMENT_REJECTED` | payment | room: odayı geri verir (**telafi**); booking: `REJECTED` |
| `BOOKING_CONFIRMED` | booking | (şimdilik kimse) |

Mutlu yol 0,5–0,7 saniyede tamamlandı; outbox 100 ms'de bir tarandığı için her adım bir polling gecikmesi ekliyor. Endpoint bu yüzden `202 Accepted` dönüyor: istek alındı, sonuç henüz belli değil.

## 1. Telafi: neyi geri almak gerekir?

**Sadece tamamlanmış adımlar telafi edilir.**

| Nerede başarısız oldu? | Öncesinde ne tamamlandı? | Telafi |
|---|---|---|
| Oda yok | hiçbir şey | yok; ödeme hiç başlamıyor |
| Ödeme reddedildi | oda ayrıldı | odayı geri ver |

Adım sırası da buna göre seçildi: geri alması zahmetli olan adım (para çekmek) sonda.

İlk halinde oda yokken room servisi hiçbir şey yayınlamıyordu ve rezervasyon sonsuza kadar `PENDING` kalıyordu. **Başarısızlık da bir olaydır**: her adım ya "yaptım" ya "yapamadım" demeli.

## 2. Telafi iki kez çalışırsa

1 odalı otelde telafiden sonra aynı telafi olayını tekrar gönderdim. Yol haritasındaki "servis çöktü" senaryosunu process'i öldürerek değil, olayı tekrar yayınlayarak test ettim.

| Tekrar gelen telafi yeni bir `eventId` taşıyorsa | Oda sayısı |
|---|---|
| Sadece inbox | **2** ❌ (var olmayan bir oda) |
| Inbox + rezervasyon kaydı | **1** ✅ |

Inbox aynı `eventId`'yi yakalıyor, ama olay yeni bir ID ile tekrar yayınlanırsa onu yeni sanıyor (P6'daki inbox / ledger farkı). `available + 1` idempotent değil; "**bu rezervasyonun** blokesini kaldır" ise idempotent:

```sql
UPDATE room_reservations SET status = 'RELEASED'
WHERE booking_id = :bookingId AND status = 'HELD'     -- 0 satır = zaten geri verilmiş, dokunma
```

Aynı kontrol, odası hiç ayrılmamış bir rezervasyon için gelen telafiyi de etkisiz kılıyor.

## 3. Son oda ve semantic lock

Tek oda var. Alice odayı ayırdı, ödemesi sürüyor (testte 2 sn); tam o sırada Bob istiyor.

| Alice'in ödemesi | Bob: semantic lock yok | Bob: semantic lock var |
|---|---|---|
| Reddedildi | `REJECTED`, oda **boş kaldı** ❌ | `CONFIRMED` ✅ |
| Alındı | `REJECTED` ✅ | `REJECTED` ✅ |

Saga **isolation sağlamıyor**: Bob, Alice'in henüz kesinleşmemiş ara durumunu görüp ona göre karar aldı. Oda sayısı 0 iken iki farklı durum var: *kesin dolu* ve *şimdilik tutuluyor*. Bunu bir durum alanıyla ayırdım:

```
Alice: HELD     Bob: WAITING
   ├─ PAYMENT_REJECTED  → Alice: RELEASED  → Bob: HELD, ödemeye geçer
   └─ PAYMENT_COMPLETED → Alice: CONFIRMED → Bob: ROOM_UNAVAILABLE
```

| | `SELECT ... FOR UPDATE` | Semantic lock (`HELD`) |
|---|---|---|
| **Süre** | Tek transaction, milisaniyeler | Ödeme adımı boyunca, saniyeler |
| **Kim tutuyor?** | Veritabanı | Uygulamanın durum alanı |
| **Ne için?** | Bob beklemeye yazılırken Alice'in sonucunun araya girmesini önlemek | "Bu oda henüz kesinleşmedi" demek |

**Bedeli ve eksiği:** Bob cevabı daha geç alıyor. Ödeme servisi hiç cevap vermezse Alice `HELD`, Bob `WAITING` kalır; bir zaman aşımı gerekiyor. Burada yok, P8'in konusu.

## 4. Zorluk notu: bu rezervasyon şu an hangi adımda?

Bob beklerken logda görünen tek şey (okunaklı olsun diye `bookingId` yerine isim yazdım):

```
27.714  [booking]        bob → BOOKING_REQUESTED
                         ... 2 saniye sessizlik ...
29.836  [room-inventory] bob → ROOM_RESERVED
```

- `GET /bookings/{id}` sadece `PENDING` diyor: oda mı bekleniyor, ödeme mi, belli değil.
- Bob'un `WAITING` olduğunu hiçbir log söylemiyor; room servisinin tablosuna bakmak gerekiyor.
- Bütün yolculuğu görmek için **üç servisin de** logunu okuyup birleştirmek gerekti. Burada `grep` yetti, çünkü üç servis tek uygulamada; gerçekte üç ayrı log olurdu ve onları `bookingId` ile eşleştirmek gerekirdi.
- Akışın kendisi de hiçbir dosyada bütün halinde yazmıyor. Yukarıdaki olay tablosunu üç servisin `switch`'lerini okuyarak çıkardım.

Choreography'nin artısı servislerin birbirini tanımaması. Eksisi, "ne oluyor?" sorusunun tek bir cevap yeri olmaması. P8'de aynı tür bir işi orkestratörle yapıp karşılaştıracağım.

## Yol üstünde öğrendiklerim (tuzaklar)

- **Her servise ayrı `groupId`.** Üç servis de aynı topic'i dinliyor; aynı grupta olsalardı her olay sadece birine giderdi.
- **Ortak inbox tablosunda anahtar `servis:eventId`.** Sadece `eventId` olsaydı, bir servisin işlediği olayı diğeri "duplicate" sanıp atlardı.
- **`Propagation.MANDATORY`.** Outbox ve inbox metotları açık bir transaction yoksa hata veriyor; iş verisinden ayrı commit edilmeleri yanlışlıkla bile mümkün değil.
- **Olay, sonraki servisin ihtiyacını taşımalı.** Payment, booking'in tablosunu okuyamadığı için tutar olayın içinde. Bekleyen Bob'un saga'sına devam edebilmek için room servisi de bu bilgiyi saklıyor.
