# 0008 · `traceparent` outbox satırında ve siparişte saklanır

**Durum:** kabul edildi

## Bağlam

Bir siparişin hikâyesi beş servise, bir düzine Kafka mesajına ve birkaç zamanlanmış işe yayılıyor. OpenTelemetry trace kimliğini Kafka başlığında taşıyabiliyor, ama yalnızca mesajı **gönderen iş parçacığındaki** bağlamdan. Bizim mesajlarımızı relay, müşterinin isteği bittikten sonra başka bir iş parçacığında gönderiyor. Zamanlanmış işler (zaman aşımı, ödeme tekrarı) hiçbir isteğe ait değil, her turda yeni bir trace başlatıyor.

## Karar

- `Outbox.add` o anki bağlamı W3C `traceparent` metni olarak satıra yazar. Relay mesajı gönderirken bu metni Kafka başlığına koyar. Dinleyen servis aynı trace'e devam eder.
- Sipariş de oluşturulduğu andaki `traceparent`'ı saklar. `OrderTimeoutJob` her siparişi `TraceContexts.continueTrace` ile **o siparişin trace'inin devamı** olan bir span içinde işler. İptal ve telafi komutları siparişin hikâyesinde görünür.
- Her log satırında `traceId` var. Sipariş kimliği log mesajında.

## Alternatifler

- **Yalnızca sipariş kimliğiyle log araması:** hikâyeyi bulur ama zaman çizelgesini, hangi adımın ne kadar sürdüğünü göstermez.
- **Zamanlanmış işler için yeni trace ve span link:** standart ve "bu iş ayrı bir şey" der. Ama Jaeger'da siparişin trace'inde görünmez, ayrı aranmalı.

## Sonuçlar

- Bir sipariş, zaman aşımıyla iptal edilse bile, tek bir trace'te görünür (`TracingTest`, `TimeoutTracingTest`).
- Trace'ler çok uzun yaşayabilir: restoran zaman aşımı 5 dakika sonra aynı trace'e span ekler.
- **Bilinen boşluklar:** `PendingPaymentJob` ve `CourierSearchJob` henüz her kaydın trace'ine devam etmiyor. `DltReplayer` mesajı geri yazarken `traceparent` başlığını kopyalamıyor. İkisi de aynı yöntemle kapatılabilir.
