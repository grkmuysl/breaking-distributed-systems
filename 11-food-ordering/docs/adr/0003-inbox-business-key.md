# 0003 · Inbox anahtarı mesaj kimliği değil `tür:siparişId`

**Durum:** kabul edildi

## Bağlam

Aynı mesaj birden fazla kez gelebilir: relay gönderip damgalamadan çöker ([0002](0002-transactional-outbox.md)), ya da tüketici işi bitirip offset'i commit etmeden çöker ve Kafka mesajı yeniden verir. `CapturePayment` iki kez işlenirse müşteriden iki kez para çekilir (D2).

## Karar

Her dinleyici işe başlamadan `Inbox.firstTime(tür + ":" + kafkaAnahtarı)` çağırır. Kafka anahtarı sipariş kimliği olduğu için anahtar `CapturePayment:<siparişId>` gibi görünür. Kayıt `processed_messages` tablosuna, **işin kendisiyle aynı işlemde** yazılır: iş geri alınırsa kayıt da geri alınır, mesaj yeniden işlenebilir.

İstisnalar:
- `MenuListener` inbox kullanmaz: olay ürünün son hâli, iki kez yazmak sonucu değiştirmez.
- `notification` önce gönderir, sonra kaydeder: dış sağlayıcı çağrısı veritabanı işleminin içinde yapılmaz. Arada çökerse bildirim tekrar denenir. Bunu sağlayıcıya giden anahtar (`notification:<tür>:<siparişId>`) tanır.

## Alternatifler

- **Rastgele mesaj kimliği (`eventId`):** aynı iş olayı yeni bir kimlikle tekrar yayınlanırsa (örneğin elle yeniden gönderme) inbox onu yeni sanır. İş anahtarı bu durumu da yakalar.
- **Yalnızca işin kendisini idempotent yapmak** (şartlı UPDATE): çoğu yerde zaten öyle ([0004](0004-conditional-state-transitions.md)). Ama outbox'a yazılan yan etkiler (yeni komutlar, olaylar) de tekrarlanmamalı. Inbox bunu tek yerden garanti ediyor.

## Sonuçlar

- Bir sipariş için her mesaj türü **bir kez** işlenir. Bu bir kısıt: aynı sipariş için meşru olarak iki `ReleasePayment` gerekseydi ikincisi yutulurdu. Bu akışta her tür sipariş başına en fazla bir kez anlamlı, bilinçli bir seçim.
- `processed_messages` sonsuza kadar büyür. Üretimde Kafka'nın saklama süresinden eski kayıtlar silinebilir (bilinen sınır).
- Aynı mesajın iki kopyası aynı anda işlenirse (rebalance sırasında iki örneğe düşebilir) ikisi de "yok" görebilir. `processed_messages`'ın birincil anahtarı ikincisini durdurur ve işlemi geri alınır: tek ödeme kaydı, bankaya tek istek (`DuplicateRaceTest`, 20 tur).
