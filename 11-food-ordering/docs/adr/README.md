# Mimari karar kayıtları (ADR)

Her belge tek bir kararı anlatır: neden gerekti (bağlam), ne seçildi (karar), neler elendi (alternatifler) ve bedeli ne (sonuçlar). Kararların özeti [`../DESIGN.md`](../DESIGN.md) bölüm 6'da.

| # | Karar | Korunan kural |
|---|---|---|
| [0001](0001-orchestration-saga.md) | Ana akışta orkestrasyonlu saga, bildirimde koreografi | D1, D4–D7 |
| [0002](0002-transactional-outbox.md) | Mesajlar transactional outbox ve polling relay ile gönderilir | D1, D5 |
| [0003](0003-inbox-business-key.md) | Inbox anahtarı mesaj kimliği değil `tür:siparişId` | D2 |
| [0004](0004-conditional-state-transitions.md) | Durum değişiklikleri şartlı UPDATE ile, yarışı veritabanı çözer | D2, D3, D4 |
| [0005](0005-timeout-means-unknown.md) | Banka zaman aşımı "bilinmiyor" demek: önce kaydet, aynı anahtarla tekrar sor | D2, D5 |
| [0006](0006-menu-copy-and-price-snapshot.md) | Fiyat order'daki menü kopyasından, siparişe anlık görüntü olarak yazılır | — |
| [0007](0007-client-idempotency-key.md) | `POST /orders` müşteri kapsamlı `Idempotency-Key` ve istek parmak izi ister | D2 |
| [0008](0008-trace-through-outbox.md) | `traceparent` outbox satırında ve siparişte saklanır | Teşhis |
| [0009](0009-system-tests-real-crashes.md) | Sistem testleri gerçek container'ları SIGKILL ile öldürür, dış denetçiyle hüküm verir | Hepsi |
