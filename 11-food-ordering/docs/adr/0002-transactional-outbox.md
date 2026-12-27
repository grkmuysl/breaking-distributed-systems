# 0002 · Mesajlar transactional outbox ve polling relay ile gönderilir

**Durum:** kabul edildi

## Bağlam

Her adım iki şey yapar: kendi veritabanını değiştirir ve bir mesaj gönderir. Örneğin restoran reddedince order siparişi `CANCELLED` yapar ve payment'a `ReleasePayment` gönderir. Veritabanı ve Kafka iki ayrı sistem ve ikisini birden kapsayan bir işlem yok:

- Önce veritabanına, sonra Kafka'ya yazarsak ve arada çökersek, sipariş iptal edilmiş olur ama müşterinin parasındaki bloke **sonsuza kadar** kalır. Bu, "iptal edilen siparişin parası tutulmaz" kuralını (D5) bozar.
- Önce Kafka'ya, sonra veritabanına yazarsak ve arada çökersek, bloke kaldırılır ama sipariş hâlâ restoranı bekliyor görünür.

## Karar

Mesaj Kafka'ya değil, **aynı veritabanı işlemiyle** `outbox` tablosuna yazılır. `Outbox.add`, `Propagation.MANDATORY` ile işaretli: bir işlemin içinde çağrılmazsa hata fırlatır, böylece bu kural yanlışlıkla bile bozulamaz.

Ayrı bir `OutboxRelay` her 500 ms'de gönderilmemiş satırları sırayla okur ve Kafka'ya gönderir. Kafka mesajı aldığını onaylayınca (`send().join()`) satırı `publishedAt` zamanıyla işaretler. Mesaj anahtarı sipariş kimliği olduğu için aynı siparişin mesajları aynı partition'a düşer ve sırayla işlenir.

Ortak kod `messaging` modülünde duruyor; beş servis de aynı `Outbox`, `OutboxRelay` ve `Inbox` sınıflarını kullanıyor.

## Alternatifler

- **CDC (Debezium):** Veritabanının değişiklik günlüğünü okur; polling sorgusu gerekmez ve gecikme daha düşüktür. Ama işletilmesi gereken bir bileşen daha (Kafka Connect) eklenir. Bu projenin yükünde 500 ms'lik polling yeterli.
- **Kafka transaction'ları:** Yalnızca Kafka'dan okuyup Kafka'ya yazan akışları kapsar; Postgres'e yazmak bu işleme dahil olmaz.
- **Önce Kafka'ya yazıp kendi mesajını dinleyerek veritabanını güncellemek (event sourcing tarzı):** Her servisin kendi yazdığını görmesi gecikir ve kodun tamamının bu modele göre yeniden yazılması gerekir.

## Sonuçlar

- Durum değişikliği ve mesaj ya birlikte kalıcı olur ya da hiçbiri olmaz. Kafka kapalıyken bile sipariş verilebilir; mesajlar Kafka geri gelince gönderilir (`KafkaOutageTest`, `KafkaCrashIT`).
- **Outbox exactly-once değildir:** Relay mesajı gönderip satırı işaretleyemeden çökerse aynı mesaj tekrar gönderilir. Bu yüzden tüketicilerin idempotent olması zorunlu ([0003](0003-inbox-business-key.md)).
- Relay, Kafka mesajı aldığını onayladığı anda mesajı unutur; mesajın bundan sonraki güvenliği Kafka'nın replikasyonuna kalır. Burada tek bir broker var ve topic'ler tek kopyalı (`replicas(1)`). Üretimde replikasyon faktörü 3, `acks=all` ve `min.insync.replicas=2` gerekir.
- Bir mesaj, iş bittikten ortalama yarım saniye sonra gönderilir; akışın her adımı bu kadar yavaşlar.
- Her serviste tek bir relay var ve mesajları sırayla gönderiyor. Birden fazla relay çalışsaydı aynı satırları iki kez göndermemek için `FOR UPDATE SKIP LOCKED` gerekirdi; bunun bedeli de mesaj sırasının bozulabilmesi olurdu.
- Gönderilmiş satırlar tabloda birikiyor, çünkü bir temizlik işi yok (bilinen sınır).
