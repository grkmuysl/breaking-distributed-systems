# 0002 · Mesajlar transactional outbox ve polling relay ile gönderilir

**Durum:** kabul edildi

## Bağlam

Her adım iki şey yapar: kendi veritabanını değiştirir ve bir mesaj gönderir. Örneğin restoran reddedince order siparişi `CANCELLED` yapar ve payment'a `ReleasePayment` gönderir. Bunlar iki ayrı sistem; ikisini birden kapsayan bir işlem yok:

- Önce veritabanı, sonra Kafka: arada çökersek sipariş iptal, ama bloke **sonsuza kadar** kalır (D5 bozulur).
- Önce Kafka, sonra veritabanı: arada çökersek bloke kaldırılır, ama sipariş hâlâ restoranı bekliyor görünür.

## Karar

Mesaj Kafka'ya değil, **aynı veritabanı işlemiyle** `outbox` tablosuna yazılır. `Outbox.add` `Propagation.MANDATORY` ile işaretli: bir işlemin içinde çağrılmazsa hata fırlatır, kural yanlışlıkla bozulamaz.

Ayrı bir `OutboxRelay` her 500 ms'de gönderilmemiş satırları sırayla okur, Kafka'ya gönderir, Kafka "aldım" deyince (`send().join()`) satırı `publishedAt` ile damgalar. Mesaj anahtarı sipariş kimliği: aynı siparişin mesajları aynı partition'a, sırayla gider.

Ortak kod `messaging` modülünde; beş servis de aynı `Outbox`, `OutboxRelay` ve `Inbox`'u kullanır.

## Alternatifler

- **CDC (Debezium):** veritabanının değişiklik günlüğünü okur, polling sorgusu yok, gecikme daha düşük. Ama işletilecek bir bileşen daha (Kafka Connect) demek. Bu projenin yükünde 500 ms'lik polling yeterli.
- **Kafka transaction'ları:** yalnızca Kafka'dan Kafka'ya akışları kapsar. Postgres'e yazmak işleme dahil olmaz.
- **Önce Kafka'ya yaz, kendi mesajını dinleyerek veritabanını güncelle (event sourcing tarzı):** her servisin kendi yazısını okumasını geciktirir, kodun tamamını değiştirir.

## Sonuçlar

- Durum ve mesaj ya birlikte kalıcı olur ya hiç olmaz. Kafka kapalıyken bile sipariş verilebilir; mesajlar Kafka dönünce gider (`KafkaOutageTest`, `KafkaCrashIT`).
- **Outbox exactly-once değildir:** relay gönderip damgalamadan çökerse aynı mesaj tekrar gönderilir. Tüketiciler idempotent olmak zorunda ([0003](0003-inbox-business-key.md)).
- Relay mesajı Kafka "aldım" dediğinde unutur. Mesajın oradan sonraki güvenliği Kafka'nın replikasyonuna kalır. Burada tek broker ve `replicas(1)` var; üretimde replikasyon faktörü 3, `acks=all`, `min.insync.replicas=2` gerekir.
- Mesaj, iş bittikten ortalama yarım saniye sonra gider. Akış bu kadar yavaşlar.
- Tek relay, sırayla gönderir. Birden fazla örnek çalışsaydı aynı satırları iki kez göndermemek için `FOR UPDATE SKIP LOCKED` gerekirdi; bunun bedeli de sıranın bozulabilmesi.
- Gönderilmiş satırlar tabloda birikir. Temizlik işi yok (bilinen sınır).
