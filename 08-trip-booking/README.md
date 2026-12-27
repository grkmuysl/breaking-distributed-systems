# 08 · Trip Booking (orchestration saga)

Uçuş, otel, araç ve ödemeden oluşan bir seyahat paketi. Bir önceki projede (07 · Hotel Booking) her servis bir sonraki adımı kendisi tetikliyordu; burada adımların sırasını bilen tek yer **orkestratör**. Orkestratör servislere komut gönderiyor, cevaplarını bekliyor ve saga'nın durumunu kendi tablosunda (`trip_sagas`) tutuyor.

Orkestratörü bir seyahat acentesi çalışanı gibi düşünüyorum: havayolunu arıyor, "ayırdım" cevabını deftere yazıyor, sonra oteli arıyor.

**Konular:** orchestration, durum makinesi, ters sırayla telafi, kalıcı saga durumu, timeout, pivot adım

> **Sadeleştirme:** Orkestratör ve dört servis tek uygulamada, ayrı paketlerde duruyor ve yalnızca Kafka üzerinden konuşuyorlar. Mesajlar transactional outbox ile gönderiliyor ve inbox ile tekrarlara karşı korunuyor; outbox ve inbox tabloları ortak.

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

İki topic var: orkestratörün servislere komut gönderdiği `trip-commands` ve servislerin orkestratöre cevap verdiği `trip-replies`.

**Olay ile komut farkı:** Bir olay (örneğin `ROOM_RESERVED`) olmuş bir şeyi duyurur ve kimin dinlediğiyle ilgilenmez. Bir komut (örneğin `RESERVE FLIGHT`) belirli bir servise "bunu yap" der ve cevap bekler.

## 1. Durum makinesi

```
STARTED → FLIGHT_RESERVED → HOTEL_RESERVED → CAR_RESERVED → COMPLETED
   └──────────────┴───────────────┴───────────────┘
                          ↓
                    COMPENSATING → FAILED
```

(İlk adım olan uçuş "yok" derse geri alınacak bir şey olmadığı için `STARTED` doğrudan `FAILED` olabiliyor.)

Durum yalnızca `moveTo` metoduyla değişiyor ve izin verilmeyen bir geçişte exception fırlatılıyor. Bunun önemli olduğu yer şu: saga geri dönmeye başladıktan sonra gelen **geç bir cevap**, saga'yı tekrar ileri götüremiyor.

## 2. Telafi: ters sırayla

Araç bulunamayınca:

```
[orchestrator] → RESERVE CAR        [CAR]    → RESERVE FAILED
[orchestrator] → CANCEL HOTEL       [HOTEL]  → CANCEL OK
[orchestrator] → CANCEL FLIGHT      [FLIGHT] → CANCEL OK        → FAILED
```

Araç ayrılmadığı için iptal edilmiyor, ödeme de hiç alınmıyor. İptal komutu "bu seyahatin rezervasyonunu sil" anlamına geldiği için kendiliğinden idempotent: iki kez çalışsa da sonuç aynı. "Boş oda sayısını 1 artır" gibi bir telafi ise iki kez çalışınca fazladan oda yaratırdı.

## 3. Orkestratör ortada durursa

Orkestratörün cevap dinleyicisini durdurup seyahat başlattım:

| Ne? | Nerede duruyor? | Orkestratör kapalıyken |
|---|---|---|
| "Nerede kalmıştım?" | `trip_sagas` | kaybolmuyor |
| Gelen cevap | Kafka (`trip-replies`) | bekliyor |
| Gönderilecek komut | outbox | bekliyor |

Uçuş servisi işini yaptı, saga 2 saniye boyunca `STARTED` durumunda kaldı ve dinleyici yeniden açılınca kaldığı yerden devam edip tamamlandı. Bunun için ayrı bir "kaldığın yerden devam et" kodu yazmak gerekmedi, çünkü hiçbir bilgi bellekte tutulmuyor.

Test process'i öldürmüyor, yalnızca dinleyiciyi durduruyor. Bir cevap işlenirken çöküş olursa da sorun yok: saga durumu, inbox ve outbox aynı transaction'da yazıldığı için ya hepsi yazılıyor ya da hiçbiri.

## 4. Timeout: cevap yoksa "olmadı" değil "bilmiyorum"

Senaryo: otel servisi kapalı, orkestratör 2 saniye bekleyip vazgeçiyor, ardından otel servisi geri geliyor ve bekleyen komutu işliyor:

| Vazgeçince | Otel dönünce |
|---|---|
| **Naif:** cevap gelmediyse otel oda ayırmamış say ve yalnızca uçuşu iptal et | Saga `FAILED` ama otelde **sahipsiz bir rezervasyon** kaldı ❌ |
| **Doğru:** cevap vermeyen otele de `CANCEL` gönder | Otel önce odayı ayırdı, ardından hemen iptal etti ✅ |

(Naif sürümü ayrı bir kopyada denedim, repoda yok.)

Bu senaryonun doğru çalışması önceki konulara dayanıyor:

- `RESERVE` ve `CANCEL` komutlarının key'i aynı (`tripId`), bu yüzden aynı partition'a düşüyorlar ve **sırayla** işleniyorlar. Sıraları ters olsaydı otel önce boşuna iptal eder, sonra odayı ayırırdı.
- Cevap ile timeout aynı anda gelirse saga satırındaki `@Version` (optimistic locking) ikisinden birinin yazmasını reddediyor. Reddedilen taraf daha sonra güncel durumu okuyup yeniden deneniyor.

## 5. Pivot adım: ya geri alınamayan bir adım olsaydı?

Bu projede böyle bir adım yok, ama ödemeden sonra iptal edilemeyen bir "bileti kes" adımı olduğunu düşünelim:

```
uçuş → otel → araç → ödeme  │  BİLETİ KES  │  e-posta gönder, puan ekle
└──── compensatable ──────┘    └ pivot ┘     └──── retriable ────┘
```

- **Compensatable (telafi edilebilir):** telafisi olan, geri alınabilen adımlar.
- **Pivot:** dönüşü olmayan nokta. Bu adım başarılı olursa saga artık mutlaka tamamlanmalı.
- **Retriable (tekrar denenebilir):** pivottan sonraki adımlar. Artık geri dönülemediği için başarana kadar tekrar denenirler, bu yüzden idempotent olmaları gerekir.

Bilet adımının sonucuna göre:

| Sonuç | Ne yapılır? |
|---|---|
| Kesin hata, kesilmedi | Geri dön, öncekileri telafi et |
| Cevap yok | Geri **dönme**; aynı isteği idempotent şekilde tekrar dene. Bilet aslında kesilmişse ve parayı iade edersek, müşteri bileti bedavaya almış olur |
| Kesildi | Yalnızca ileri gidilir |

Tasarım kuralı: önce geri alınabilen adımlar, sonra tek bir pivot, en sonda da tekrar denenebilen adımlar gelmeli. Geri alınamayan bir işi "bloke et" (iptal edilebilir) ve "kesinleştir" (iptal edilemez) diye ikiye bölmek de yaygın bir yöntem; kredi kartı provizyonu böyle çalışıyor.

## Choreography ile karşılaştırma

| | Choreography (07 · Hotel Booking) | Orchestration (bu proje) |
|---|---|---|
| **Bağımlılık** | Servisler birbirinin olaylarını biliyor | Servisler sadece kendi komutunu biliyor; orkestratör hepsini biliyor |
| **"Şu an hangi adımda?"** | Üç servisin logu ve tabloları | `trip_sagas`'ta tek satır |
| **Akış nerede yazıyor?** | Üç servise dağılmış | Tek sınıfta |
| **Hata ayıklama** | Logları kimlikle birleştirmek gerekiyor | Durum satırı hangi adımda takıldığını söylüyor |
| **Araya adım eklemek** | Komşu servisler de değişiyor | Orkestratör değişiyor, yeni servis ekleniyor |
| **Timeout** | Kimin saat tutacağı belli değil | Orkestratör tutuyor |
| **Bedeli** | Akış büyüdükçe takibi zor | Fazladan bir bileşen; durursa bütün saga'lar bekliyor |

## Bilinen sınırlar

- **Başarısız bir iptal ele alınmıyor.** Orkestratör, `CANCEL` cevabının `success` alanına bakmadan bir önceki adıma geçiyor. Servisler şu an iptale her zaman "OK" dediği için bu sorun görünmüyor; gerçek bir sistemde tekrar deneme ve alarm gerekir.
- **Timeout yalnızca ileri giderken var.** Telafi sırasında bir servis hiç geri gelmezse saga `COMPENSATING` durumunda kalıyor ve önceki adımların iptali de bekliyor.

## Kendini test et

**Saga ACID'in hangi harfini sağlamaz ve pratik sonucu ne?**

**I (isolation).** Ara adımlar tek tek commit edildiği için başkaları yarım kalmış bir işi görüp ona göre karar verebiliyor. Örneğin otel rezervasyonu projesinde Bob, Alice'in henüz kesinleşmemiş oda blokesini gördüğü için reddedildi; Alice'in ödemesi başarısız olunca oda boş kaldı. Çözümü uygulama seviyesinde: odanın "tutuluyor" (`HELD`) durumunu bir semantic lock olarak kullanıp Bob'u reddetmek yerine bekletmek.

**Telafi adımı başarısız olursa ne yaparsın?**

Tekrar denerim. Telafiden vazgeçilemez, çünkü geri dönüşü de geri almanın bir yolu yok. Tekrar denemenin güvenli olması için telafinin idempotent olması gerekir. Denemeler yine de sonuç vermiyorsa sessizce denemeye devam etmek yetmez: bir alarm çalmalı ve biri elle müdahale etmeli. Bu, işlenemeyen mesajları bir dead letter topic'e ayırıp incelemeye benziyor.

**Choreography ne zaman orchestration'dan daha iyi bir seçimdir?**

Adım sayısı az olduğunda ve adımlar birbirine bağlı olmadığında. Örneğin "sipariş verildi" olayını duyup e-posta atan, puan ekleyen ve rapor tutan servislerin bir sırası ya da ortak bir telafisi yok; yeni bir dinleyici eklemek diğerlerini etkilemiyor. Sıra, telafi ve timeout önemliyse ya da akış takibi zorlaşacak kadar büyüdüyse orchestration daha iyi bir seçim.
