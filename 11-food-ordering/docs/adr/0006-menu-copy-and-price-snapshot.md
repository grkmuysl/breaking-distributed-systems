# 0006 · Fiyat order'daki menü kopyasından, siparişe anlık görüntü olarak yazılır

**Durum:** kabul edildi

## Bağlam

Fiyatın sahibi restoran. Ama sipariş verilirken order'ın da fiyatı bilmesi gerekiyor, çünkü bloke edilecek tutar bu fiyattan hesaplanıyor. Müşterinin gönderdiği fiyata güvenilemez. Fiyatı her siparişte restorana senkron sormak da her siparişi restoranın o an ayakta olmasına bağlar.

Restoran fiyatı, sipariş verildikten sonra değiştirebilir. Müşteri hangi fiyatı ödemeli?

## Karar

- Restoran her menü değişikliğini outbox ile `restaurant.menu` topic'ine yazar. Topic **sıkıştırılmış** (`compact`): ürün başına yalnızca son mesaj kalır.
- Order bu topic'i kendi tüketici grubuyla en baştan okur (`earliest`) ve `menu_copy` tablosunu günceller. Böylece yeni başlatılan bir order örneği de menünün tamamını öğrenir.
- `Pricing` fiyatı yalnızca bu kopyadan hesaplar. Müşteri yalnızca ürünleri ve adetleri gönderir, bir de ekranda gördüğü toplamı (`expectedTotalKurus`). Toplam tutmazsa **409 `PRICE_CHANGED`** döner ve müşteriye yeni toplam gösterilir; müşteri onaylamadığı bir tutarı ödemez.
- Sipariş satırları ürün adı ve birim fiyatıyla birlikte **anlık görüntü** olarak saklanır ve fişle restorana gönderilir. Restoran, kısa bir tolerans süresi içinde (`restaurant.price-grace`, 5 dk) eski fiyatı kabul eder. Fiyat bundan daha eskiyse ya da ürün artık yoksa fişi hemen reddeder.

## Alternatifler

- **Sipariş anında restorana senkron fiyat sorgusu:** Fiyat her zaman güncel olur. Ama restoran çöktüğünde sipariş verilemez ve her siparişin gecikmesi artar.
- **Müşterinin gönderdiği fiyatı kullanmak:** Bu durumda fiyatı müşteri kendisi belirlemiş olur.
- **Paylaşılan veritabanı:** Her servisin kendi veritabanına sahip olması kararını ([DESIGN.md K2](../DESIGN.md)) bozar.

## Sonuçlar

- Order, restoran kapalıyken de doğru fiyatla sipariş alabiliyor.
- Kopya **sonunda tutarlı**: yeni eklenen bir ürün order'a ulaşana kadar o ürünle verilen sipariş `400 UNKNOWN_ITEM` alır. Sistem testleri bu yüzden siparişi 201 cevabı gelene kadar tekrar gönderiyor.
- Fiyat değişikliği ile sipariş arasında bir yarış penceresi var. Restoranın tolerans süresi bu pencereyi kapatıyor; gecikme daha uzun olursa sipariş reddediliyor ve bloke kaldırılıyor.
