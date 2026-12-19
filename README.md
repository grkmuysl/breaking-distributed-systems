# Breaking Distributed Systems
Dağıtık sistem problemlerini önce bozup sonra düzelttiğim projeler.

| # | Proje | Problem | Durum |
|---|-------|---------|-------|
| 01 | [ticket-overselling](01-ticket-overselling) | Lost update, overselling | ✅ |
| 02 | [transfer-deadlock](02-transfer-deadlock) | Deadlock, write skew, ledger | ✅ |
| 03 | [kafka-ordering](03-kafka-ordering) | Sıralama, consumer group, offset commit | ✅ |
...

## Öğrendiklerim

### 01 · Ticket Overselling
- `SELECT → kontrol → UPDATE` akışı, READ COMMITTED'da 500 eşzamanlı istekte 100 koltuk için **500 bilet** sattı; sayaç ise sadece ~53 azaldı. Lost update veride iz bırakmıyor, kanıt ayrı bir `tickets` tablosundan geldi.
- 4 düzeltmenin hepsi doğru çalıştı. En hızlısı tek bir **atomik UPDATE** (`... WHERE remaining > 0`) oldu; tek satıra yoğun yükte optimistic locking istek başına ~1.4 retry yaptı.
- Kural: tek SQL'e sığıyorsa atomik UPDATE, arada mantık ve sık çakışma varsa pessimistic, nadir çakışmada optimistic, çok satıra bağlı kurallarda (write skew) SERIALIZABLE.
- [Detaylar ve ölçümler →](01-ticket-overselling/README.md)

### 02 · Transfer Deadlock
- Önce gönderen, sonra alıcıyı `FOR UPDATE` ile kilitlemek, 100 zıt yönlü transferde **~90 deadlock** üretti ve ~30 sn sürdü: Postgres her deadlock'u ancak 1 sn'lik `deadlock_timeout`'tan sonra çözüyor. Toplam para hiç değişmedi; deadlock veriyi bozmuyor, işlemi başarısız yapıyor.
- Kilitleri **hesap ID'sine göre sıralı** almak deadlock'u sıfıra indirdi ve aynı işi ~200 kat hızlı (~0,16 sn) yaptı.
- Bakiyeyi kayıtların toplamı yapan **ledger**'da kilitlenecek bakiye satırı yok; kilit kaldırılınca 100 TL'lik hesaptan 13–16 kez 10 TL çekilebildi (write skew). Mutabakat sorguları bunu yakalamadı: "defter tutarlı" ile "kurallara uyuldu" ayrı kontroller.
- [Detaylar ve ölçümler →](02-transfer-deadlock/README.md)

### 03 · Kafka Ordering
- Sıra Kafka'da **partition başına** garanti; key'siz mesajlar 3 paralel consumer'da 300 olaydan 60'ının sırasını bozdu, `orderId`'yi key yapmak sıfıra indirdi. Sürpriz: varsayılan *sticky partitioner* küçük yükte key'siz mesajların hepsini tek partition'a yazdığı için "6 partition + key yok" tek başına hiçbir şeyi bozmadı.
- Partition sayısı paralel consumer sayısının üst sınırı: 6 partition'a 8 consumer koyunca 2'si boşta kaldı. `close()` çağırmadan ölen consumer'ın partition'ları **45 sn** (`session.timeout.ms`) sahipsiz kaldı; shutdown hook + `wakeup()` ile rebalance hemen geldi.
- Kayıp auto-commit'ten değil, **işlemeyi bitirmeden commit etmekten** geliyor: önce commit → 50 kayıp, auto-commit + işi thread pool'a devretmek → 750 kayıp, önce işle sonra commit → 0 kayıp ama 50 çift işleme. Doğru seçim at-least-once + idempotent consumer.
- [Detaylar ve ölçümler →](03-kafka-ordering/README.md)
