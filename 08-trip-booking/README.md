# 08 · Trip Booking (orchestration saga)

Bir seyahat paketi: uçuş + otel + araç + ödeme. P7'de her servis kendi sırasını biliyordu; burada sırayı bilen tek yer **orkestratör**. Servislere komut gönderiyor, cevabı bekliyor, saga'nın durumunu kendi tablosunda (`trip_sagas`) tutuyor.

Orkestratörü bir seyahat acentesi çalışanı gibi düşünüyorum: havayolunu arıyor, "ayırdım" cevabını deftere yazıyor, sonra oteli arıyor.

**Konular:** orchestration, durum makinesi, ters sırayla telafi, kalıcı saga durumu, timeout, pivot adım

> **Sadeleştirme:** Orkestratör ve dört servis tek uygulamada, ayrı paketlerde; sadece Kafka üzerinden konuşuyorlar. Mesajlaşma P5'in outbox'ı ve P6'nın inbox'ı, tablolar ortak.

## Çalıştırma

Docker açık olmalı; container'ları Testcontainers kendisi başlatıyor.

```bash
./mvnw test                         # hepsi
./mvnw test -Dtest=TimeoutTest      # tek bir sınıf
```

## Yapı

```
src/main/java/com/gorkemuysal/trip
├── orchestrator
│   ├── SagaStatus          ← durumlar ve izin verilen geçişler
│   ├── TripSaga            ← "şu an hangi adımdayız?" sorusunun tek cevap yeri
│   ├── TripOrchestrator    ← ileri: sıradakini iste; geri: öncekini iptal et
│   └── SagaTimeoutJob      ← cevap vermeyeni bekleyen saga'ları geri çevirir
├── flight, hotel, car, payment   ← komutu al, yap, cevap ver
└── messaging               ← Command, Reply, outbox, inbox
```

İki topic var: `trip-commands` (orkestratör → servisler) ve `trip-replies` (servisler → orkestratör).

**Olay ile komut farkı:** P7'deki `ROOM_RESERVED` "oldu bitti" diyordu. Buradaki `RESERVE FLIGHT` "bunu yap" diyor ve cevap bekliyor.

## 1. Durum makinesi

```
STARTED → FLIGHT_RESERVED → HOTEL_RESERVED → CAR_RESERVED → COMPLETED
   └──────────────┴───────────────┴───────────────┘
                          ↓
                    COMPENSATING → FAILED
```

(İlk adım olan uçuş "yok" derse geri alınacak bir şey olmadığı için `STARTED` doğrudan `FAILED` olabiliyor.)

Durum sadece `moveTo` ile değişiyor ve izin verilmeyen geçişte exception fırlatıyor. Önemli olduğu yer: saga geri dönmeye başladıktan sonra gelen **geç bir cevap** onu tekrar ileri götüremiyor.

## 2. Telafi: ters sırayla

Araç bulunamayınca:

```
[orchestrator] → RESERVE CAR        [CAR]    → RESERVE FAILED
[orchestrator] → CANCEL HOTEL       [HOTEL]  → CANCEL OK
[orchestrator] → CANCEL FLIGHT      [FLIGHT] → CANCEL OK        → FAILED
```

Araç ayrılmadığı için iptal edilmiyor, ödeme de hiç alınmıyor. İptal "bu seyahatin rezervasyonunu sil" olduğu için kendiliğinden idempotent (P7'deki "sayıyı 1 artır"ın aksine).

## 3. Orkestratör ortada durursa

Orkestratörün cevap dinleyicisini durdurup seyahat başlattım:

| Ne? | Nerede duruyor? | Orkestratör kapalıyken |
|---|---|---|
| "Nerede kalmıştım?" | `trip_sagas` | kaybolmuyor |
| Gelen cevap | Kafka (`trip-replies`) | bekliyor |
| Gönderilecek komut | outbox | bekliyor |

Uçuş işini yaptı, saga 2 saniye boyunca `STARTED`'da kaldı, dinleyici açılınca kaldığı yerden devam edip tamamlandı. Bunun için ayrı bir "devam et" kodu gerekmedi: hiçbir bilgi bellekte değil.

Test, process'i öldürmüyor, sadece dinleyiciyi durduruyor. Cevabın işlenmesi sırasındaki çökmede ise saga durumu, inbox ve outbox aynı transaction'da olduğu için ya hepsi yazılıyor ya hiçbiri.

## 4. Timeout: cevap yoksa "olmadı" değil "bilmiyorum"

Otel kapalı, orkestratör 2 saniye bekleyip vazgeçiyor, sonra otel geri geliyor:

| Vazgeçince | Otel dönünce |
|---|---|
| **Naif:** "cevap yok = ayırmadı", sadece uçuşu iptal et | Saga `FAILED` ama otelde **sahipsiz rezervasyon** ❌ |
| **Doğru:** otele de `CANCEL` gönder | Otel ayırdı, hemen iptal etti ✅ |

(Naif hali ayrı bir kopyada denedim, repoda yok.)

Önceki projeler burada buluşuyor:

- `RESERVE` ve `CANCEL` aynı key'e (`tripId`) sahip, yani aynı partition'da **sıralı** (P3). Ters gelselerdi önce boşa iptal eder, sonra odayı ayırırdı.
- Cevap ile timeout aynı anda gelirse `@Version` birini kaybettiriyor (P1); kaybeden daha sonra güncel durumla tekrar deneniyor.

## 5. Pivot adım: ya geri alınamayan bir adım olsaydı?

Bu projede yok, ama ödemeden sonra iptal edilemeyen bir "bileti kes" adımı olsaydı:

```
uçuş → otel → araç → ödeme  │  BİLETİ KES  │  e-posta gönder, puan ekle
└──── compensatable ──────┘    └ pivot ┘     └──── retriable ────┘
```

- **Compensatable:** telafisi var, geri alınabilir.
- **Pivot:** dönüşü olmayan nokta. Başarılı olursa saga artık mutlaka tamamlanmalı.
- **Retriable:** pivottan sonrası. Geri dönülemediği için başarana kadar tekrar denenir, bu yüzden idempotent olmalı.

Bilet adımının sonucuna göre:

| Sonuç | Ne yapılır? |
|---|---|
| Kesin hata, kesilmedi | Geri dön, öncekileri telafi et |
| Cevap yok | Geri **dönme**; aynı isteği idempotent şekilde tekrar dene. Kesilmişse ve parayı iade edersek müşteride bedava bilet kalır |
| Kesildi | Sadece ileri |

Tasarım kuralı: önce geri alınabilenler, sonra tek pivot, en son tekrar denenebilenler. Geri alınamayan işi "bloke et" (iptal edilebilir) ve "kesinleştir" (edilemez) diye ikiye bölmek de yaygın; kredi kartı provizyonu böyle çalışıyor.

## P7 ile karşılaştırma

| | P7 choreography | P8 orchestration |
|---|---|---|
| **Bağımlılık** | Servisler birbirinin olaylarını biliyor | Servisler sadece kendi komutunu biliyor; orkestratör hepsini biliyor |
| **"Şu an hangi adımda?"** | Üç servisin logu ve tabloları | `trip_sagas`'ta tek satır |
| **Akış nerede yazıyor?** | Üç servise dağılmış | Tek sınıfta |
| **Hata ayıklama** | Logları kimlikle birleştirmek gerekiyor | Durum satırı hangi adımda takıldığını söylüyor |
| **Araya adım eklemek** | Komşu servisler de değişiyor | Orkestratör değişiyor, yeni servis ekleniyor |
| **Timeout** | Kimin saat tutacağı belli değil | Orkestratör tutuyor |
| **Bedeli** | Akış büyüdükçe takibi zor | Fazladan bir bileşen; durursa bütün saga'lar bekliyor |

## Bilinen sınırlar

- **Başarısız iptal ele alınmıyor.** Orkestratör `CANCEL` cevabının `success` alanına bakmadan bir önceki adıma geçiyor. Servisler şu an iptale hep "OK" dediği için görünmüyor; gerçekte tekrar deneme ve alarm gerekir.
- **Timeout sadece ileri giderken var.** Servis hiç geri gelmezse saga `COMPENSATING`'de kalıyor ve önceki adımların iptali de bekliyor.

## Kendini test et

**Saga ACID'in hangi harfini sağlamaz ve pratik sonucu ne?**

**I (isolation).** Ara adımlar commit edildiği için başkaları yarım kalmış işi görüp ona göre karar verebiliyor. P7'de Bob, Alice'in kesinleşmemiş oda blokesini görüp reddedildi; Alice'in ödemesi düşünce oda boş kaldı. Çözümü uygulama seviyesinde: semantic lock (`HELD`).

**Telafi adımı başarısız olursa ne yaparsın?**

Tekrar denerim; telafiden vazgeçilemez, çünkü geri dönüşün geri dönüşü yok. Bunun için telafi idempotent olmalı. Denemeler de sonuç vermiyorsa sessizce sürdürmek yetmez: alarm ve elle müdahale gerekir (P6'daki DLT mantığı).

**Choreography ne zaman orchestration'dan daha iyi bir seçimdir?**

Az adım varsa ve adımlar birbirine bağlı değilse. "Sipariş verildi" olayını duyup e-posta atan, puan ekleyen, rapor tutan servislerin sırası ve ortak telafisi yok; yeni bir dinleyici eklemek kimseyi etkilemiyor. Sıra, telafi ve timeout önemliyse, ya da akış takibi zorlaşacak kadar büyüdüyse orchestration.
