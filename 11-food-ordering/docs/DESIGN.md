# Yemek Sipariş Platformu — Tasarım Belgesi

## 1. Amaç ve akış

Müşteri sipariş verir; para bloke edilir, restoran onaylar, para tahsil edilir, kurye atanır, sipariş teslim edilir. Her adım bozulabilir; bu belge her bozulmada sistemin ne yaptığını ve neyi **asla** yapmadığını tanımlar.

```
sipariş → ödeme BLOKE → restoran onayı → ödeme TAHSİL → kurye ataması → teslimat
```

Servisler: `order`, `payment`, `restaurant`, `courier`, `notification`.

## 2. Hata senaryoları

| Ne oldu? | Ne yapıyoruz? |
|---|---|
| Kart reddedildi | Sipariş iptal. Restoran hiç haberdar olmaz; müşteriye "başka kartla dene" denir. |
| Restoran reddetti | Bloke kaldırılır, sipariş iptal. |
| Restoran 5 dk sessiz | Müşteri "onay bekleniyor" görür. Süre dolunca bloke kaldırılır, sipariş iptal; geç gelen onay reddedilir. |
| Kurye bulunamadı | 30 dk boyunca aralıklarla tekrar denenir. Sonra iptal: müşteriye iade, restorana yine ödeme, maliyeti platform üstlenir. |
| Banka cevap vermedi | Sonuç "bilinmiyor" sayılır; aynı anahtarla tekrar denenir, sonra bankaya sorulur. Süre dolarsa bloke kaldırma isteği koşulsuz gönderilir. |
| İptal ile geç gelen cevap yarışı | Durum geçişleri şartlıdır ("hâlâ X durumundaysan"); ilk gelen kazanır, ikinci reddedilir. |

**Bekleme süresi kuralı:** iptal ucuzsa kısa bekle (restoran: 5 dk, yalnızca bloke var), pahalıysa uzun bekle (kurye: 30 dk, yemek pişmiş).

**İş kuralı:** restoran onayladıktan sonra müşteri siparişi iptal edemez.

## 3. Veri sahipliği

Her servisin kendi veritabanı vardır; hiçbir servis başkasının veritabanına bağlanmaz. Her verinin tek bir gerçek sahibi vardır, diğerleri yalnızca kopya tutar.

| Veri | Sahibi |
|---|---|
| Sipariş durumu, içeriği, sipariş anındaki fiyat | `order` |
| Menü, güncel fiyat, açık/kapalı | `restaurant` |
| Ödeme kaydı (bloke, tahsil, iade) | `payment` |
| Kurye konumu, müsaitlik, sipariş ataması | `courier` |
| Bildirim geçmişi | `notification` |

`order`, fiyatın ve atanan kuryenin **anlık görüntüsünü** saklar. Restoran fiyatı sonradan değiştirse de sipariş, müşterinin anlaştığı fiyatla kalır.

## 4. Koordinasyon

- **Ana akış: orkestrasyon.** Şef `order` servisidir. Bekleme, tekrar deneme ve iptal kararlarını tek yerden verir. Siparişin durumu da onda olduğu için şartlı durum geçişleri tek bir veritabanında yapılır.
- **Bildirimler: koreografi.** Servisler "şu oldu" diye olay yayınlar; `notification` dinler ve müşteriye ne söyleneceğine kendisi karar verir. Kimse onu beklemez; SMS sağlayıcısı çökse sipariş akışı durmaz.

**Kural:** sonucu beklenen işler orkestrasyonla, kimsenin beklemediği yan etkiler koreografiyle.

## 5. Değişmez kurallar

Kaos testlerinden sonra her biri bir sorguyla kontrol edilir; sorgu **boş** dönmelidir.

| # | Asla… |
|---|---|
| D1 | Süresi dolmuş halde bekleme durumunda sipariş kalmaz |
| D2 | Bir sipariş için para iki kez tahsil edilmez, iki kez iade edilmez |
| D3 | Bir siparişin birden fazla aktif kurye ataması olmaz |
| D4 | İptal edilmiş siparişin aktif kurye ataması olmaz |
| D5 | İptal edilmiş siparişin parası tutulmuş kalmaz (bloke serbest ya da tahsilat iade edilmiş) |
| D6 | Teslim edilmiş siparişin parası tahsil edilmemiş olmaz |
| D7 | Parası tahsil edilmiş sipariş ne ilerliyor, ne teslim edilmiş, ne de iade edilmiş halde olmaz |

D4–D7 iki servisin verisini karşılaştırır. Bu yüzden iki veritabanını da okuyan harici bir denetçiyle (`system-tests/ConsistencyAuditor`) kontrol edilir. D1–D3 her servisin kendi `ConsistencyAudit` sınıfında da var.

## 6. Kararlar

Her kararın bağlamı, alternatifleri ve bedeli [`adr/`](adr/README.md) klasöründe.

| # | Karar | Neden | Korunan |
|---|---|---|---|
| K1 | Önce bloke, sonra restoran onayı, sonra tahsil | Yemek geri alınamaz, para hareketi alınabilir. Geri alınamayanı sona koy. | Pişen yemek ödemesiz kalmaz |
| K2 | Servis başına veritabanı, anlık görüntü | Bağımsız değişim, hata yalıtımı | — |
| K3 | Orkestrasyon (`order`), bildirimde koreografi | Kararlar tek yerde; yan etkiler akışı durdurmaz | D1 |
| K4 | Outbox | Veritabanı yazısı ile mesaj gönderimi ayrı sistemler. Mesaj aynı işlemle tabloya yazılır, relay sonra gönderir. | D1, D5 |
| K5 | Inbox ve siparişten türeyen idempotency anahtarı (`bloke-42`) | Outbox mesajı kaybetmez ama tekrarlayabilir. Inbox bizim tarafı, `Idempotency-Key` bankayı korur. | D2 |
| K6 | Zaman aşımı "bilinmiyor" sayılır | Durum çağrıdan önce kaydedilir; aynı anahtarla, aralıklar açılarak denenir; sonra bankaya sorulur; süre dolarsa bloke kaldırma koşulsuz gönderilir. | D1, D2, D5 |
| K7 | OpenTelemetry tracing; her logda traceId ve orderId | traceId tek istek zincirini, orderId siparişin tüm hikâyesini anlatır. Zamanlayıcılar yeni trace başlattığı için ikisi de gerekir. traceId outbox satırında saklanır, yoksa relay'de kopar. | Teşhis |
| K8 | Fiyat order'daki menü kopyasından (sıkıştırılmış `restaurant.menu`), satırlar anlık görüntü | Müşterinin gönderdiği fiyata güvenilmez, restorana senkron sormak onu kritik yola sokar | — |
| K9 | `POST /orders` için müşteri kapsamlı `Idempotency-Key` ve istek parmak izi | İçerideki bütün idempotency siparişId'den türer; siparişId'yi üreten isteğin kendisi de tekrar denenebilir olmalı | D2 |
| K10 | Sistem testleri gerçek container'ları SIGKILL ile öldürür, dış denetçi hüküm verir | "Herhangi bir an çökse de" iddiası ancak gerçekten öldürerek test edilir | Hepsi |

## 7. Bilinen riskler

- **Yarış durumları** (iptal ile geç onay, iptal ile geç kurye kabulü) şartlı geçişlerle çözülür; servis testleri ve `ChaosIT` bunları kapsıyor.
- **Koşulsuz telafi** bankanın "kaldırılacak bloke yok" cevabını hata saymamasını gerektirir.
- **Platform zararı:** kurye bulunamayan siparişlerde yemek maliyeti platforma kalır; bu iş kararıdır, teknik değil.
