# 0003 · Inbox anahtarı mesaj kimliği değil `tür:siparişId`

**Durum:** kabul edildi

## Bağlam

Aynı mesaj birden fazla kez gelebilir. Relay mesajı gönderip satırı işaretleyemeden çökebilir ([0002](0002-transactional-outbox.md)) ya da tüketici işi bitirip offset'i commit edemeden çökebilir ve Kafka mesajı yeniden teslim eder. `CapturePayment` iki kez işlenirse müşteriden iki kez para çekilir; bu, "çift tahsilat ya da iade yok" kuralını (D2) bozar.

## Karar

Her dinleyici işe başlamadan `Inbox.firstTime(tür + ":" + kafkaAnahtarı)` çağırır. Kafka anahtarı sipariş kimliği olduğu için anahtar `CapturePayment:<siparişId>` gibi görünür. Kayıt `processed_messages` tablosuna **işin kendisiyle aynı işlemde** yazılır: iş geri alınırsa kayıt da geri alınır ve mesaj yeniden işlenebilir.

İki istisna var:
- `MenuListener` inbox kullanmaz, çünkü olay ürünün son hâlini taşıyor ve aynı hâli iki kez yazmak sonucu değiştirmiyor.
- `notification` önce bildirimi gönderir, sonra kaydeder, çünkü dış sağlayıcıya yapılan çağrı bir veritabanı işleminin içinde yapılmamalı. Arada çökerse bildirim tekrar denenir; bu tekrarı, sağlayıcıya gönderilen anahtar (`notification:<tür>:<siparişId>`) sayesinde sağlayıcı tanır.

## Alternatifler

- **Rastgele mesaj kimliği (`eventId`):** Aynı iş olayı yeni bir kimlikle tekrar yayınlanırsa (örneğin biri onu elle yeniden gönderirse) inbox onu yeni bir mesaj sanır. İş anahtarı bu durumu da yakalar.
- **Yalnızca işin kendisini idempotent yapmak** (şartlı UPDATE ile): Çoğu yerde iş zaten böyle yapılıyor ([0004](0004-conditional-state-transitions.md)). Ama işin outbox'a yazdığı yan etkilerin (yeni komutların ve olayların) da tekrarlanmaması gerekiyor; inbox bunu tek bir yerden garanti ediyor.

## Sonuçlar

- Bir sipariş için her mesaj türü yalnızca **bir kez** işlenir. Bu bir kısıt: aynı sipariş için gerçekten iki ayrı `ReleasePayment` gerekseydi ikincisi atlanırdı. Bu akışta her mesaj türü sipariş başına en fazla bir kez anlamlı olduğu için bu bilinçli bir seçim.
- `processed_messages` sonsuza kadar büyüyor. Üretimde, Kafka'nın saklama süresinden daha eski kayıtlar silinebilir (bilinen sınır).
- Aynı mesajın iki kopyası aynı anda işlenirse (rebalance sırasında mesaj iki örneğe düşebilir) ikisi de kaydı "yok" görebilir. Bu durumda `processed_messages`'ın birincil anahtarı ikinci yazmayı durdurur ve ikinci işlem geri alınır. Sonuçta tek bir ödeme kaydı olur ve bankaya tek bir istek gider (`DuplicateRaceTest`, 20 tur).
