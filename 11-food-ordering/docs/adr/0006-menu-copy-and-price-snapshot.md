# 0006 · Fiyat order'daki menü kopyasından, siparişe anlık görüntü olarak yazılır

**Durum:** kabul edildi

## Bağlam

Fiyatın sahibi restoran. Ama sipariş verilirken order'ın fiyatı bilmesi gerekiyor: bloke edilecek tutar bu. Müşterinin gönderdiği fiyata güvenilemez. Restorana senkron sormak da her siparişi restoranın ayakta olmasına bağlar.

Restoran fiyatı, sipariş verildikten sonra değiştirebilir. Müşteri hangi fiyatı ödemeli?

## Karar

- Restoran her menü değişikliğini outbox ile `restaurant.menu` topic'ine yazar. Topic **sıkıştırılmış** (`compact`): ürün başına yalnızca son mesaj kalır.
- Order bu topic'i baştan okur (`earliest`, kendi tüketici grubu) ve `menu_copy` tablosunu günceller. Yeni bir order örneği de menünün tamamını öğrenir.
- `Pricing` fiyatı yalnızca bu kopyadan hesaplar. Müşteri yalnızca ürün ve adet gönderir, artı ekranda gördüğü toplamı (`expectedTotalKurus`). Toplam tutmazsa **409 `PRICE_CHANGED`** döner ve yeni toplam gösterilir: müşteri onaylamadığı bir tutarı ödemez.
- Sipariş satırları ad ve birim fiyatla **anlık görüntü** olarak saklanır ve restorana fişte gider. Restoran, kısa bir tolerans içinde (`restaurant.price-grace`, 5 dk) eski fiyatı kabul eder. Daha eskiyse ya da ürün yoksa fişi hemen reddeder.

## Alternatifler

- **Sipariş anında restorana senkron fiyat sorgusu:** her zaman güncel. Ama restoran çökünce sipariş verilemez ve gecikme artar.
- **Müşterinin gönderdiği fiyatı kullanmak:** müşteri fiyatı kendisi belirler.
- **Paylaşılan veritabanı:** servis başına veritabanı kararını ([DESIGN.md K2](../DESIGN.md)) bozar.

## Sonuçlar

- Order, restoran kapalıyken de doğru fiyatla sipariş alabilir.
- Kopya **sonunda tutarlı**: yeni eklenen bir ürün order'a ulaşana kadar `400 UNKNOWN_ITEM` alır. Sistem testleri bu yüzden siparişi 201 gelene kadar tekrar dener.
- Fiyat değişikliği ile sipariş arasında bir yarış penceresi var. Restoranın tolerans süresi bu pencereyi kapatır; daha uzun gecikmede sipariş reddedilir ve bloke kaldırılır.
