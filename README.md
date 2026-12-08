# Breaking Distributed Systems
Dağıtık sistem problemlerini önce bozup sonra düzelttiğim projeler.

| # | Proje | Problem | Durum |
|---|-------|---------|-------|
| 01 | [ticket-overselling](01-ticket-overselling) | Lost update, overselling | ✅ |
| 02 | transfer-deadlock | Deadlock | ⏳ |
...

## Öğrendiklerim

### 01 · Ticket Overselling
- `SELECT → kontrol → UPDATE` akışı, READ COMMITTED'da 500 eşzamanlı istekte 100 koltuk için **500 bilet** sattı; sayaç ise sadece ~53 azaldı. Lost update veride iz bırakmıyor, kanıt ayrı bir `tickets` tablosundan geldi.
- 4 düzeltmenin hepsi doğru çalıştı. En hızlısı tek bir **atomik UPDATE** (`... WHERE remaining > 0`) oldu; tek satıra yoğun yükte optimistic locking istek başına ~1.4 retry yaptı.
- Kural: tek SQL'e sığıyorsa atomik UPDATE, arada mantık ve sık çakışma varsa pessimistic, nadir çakışmada optimistic, çok satıra bağlı kurallarda (write skew) SERIALIZABLE.
- [Detaylar ve ölçümler →](01-ticket-overselling/README.md)