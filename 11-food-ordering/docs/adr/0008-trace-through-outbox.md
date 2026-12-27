# 0008 · `traceparent` outbox satırında ve siparişte saklanır

**Durum:** kabul edildi

## Bağlam

Bir siparişin hikâyesi beş servise, bir düzine Kafka mesajına ve birkaç zamanlanmış işe yayılıyor. OpenTelemetry trace kimliğini Kafka başlığında taşıyabiliyor, ama yalnızca mesajı **gönderen iş parçacığındaki** bağlamdan. Bizim mesajlarımızı relay, müşterinin isteği bittikten sonra başka bir iş parçacığında gönderiyor. Zamanlanmış işler (zaman aşımı, ödeme tekrarı) hiçbir isteğe ait değil, her turda yeni bir trace başlatıyor.

## Karar

- `Outbox.add`, o anki trace bağlamını W3C `traceparent` metni olarak outbox satırına yazar. Relay mesajı gönderirken bu metni Kafka başlığına koyar ve mesajı dinleyen servis aynı trace'e devam eder.
- Sipariş de oluşturulduğu andaki `traceparent`'ı saklar. `OrderTimeoutJob` her siparişi `TraceContexts.continueTrace` ile **o siparişin trace'inin devamı** olan bir span içinde işler. Böylece zaman aşımının başlattığı iptal ve telafi komutları da siparişin hikâyesinde görünür.
- Her log satırında `traceId` yazar; sipariş kimliği de log mesajının içinde yer alır.

## Alternatifler

- **Yalnızca sipariş kimliğiyle log araması:** Hikâyeyi bulur, ama zaman çizelgesini ve hangi adımın ne kadar sürdüğünü göstermez.
- **Zamanlanmış işler için yeni bir trace açıp siparişin trace'ine span link ile bağlamak:** Standart yöntem bu ve "bu iş ayrı bir şey" demeyi sağlıyor. Ama bu iş Jaeger'da siparişin trace'inde görünmez, ayrıca aranması gerekir.

## Sonuçlar

- Bir sipariş, zaman aşımıyla iptal edilse bile tek bir trace'te görünür (`TracingTest`, `TimeoutTracingTest`).
- Trace'ler çok uzun yaşayabilir: restoran zaman aşımı, sipariş verildikten 5 dakika sonra aynı trace'e span ekler.
- **Bilinen boşluklar:** `PendingPaymentJob` ve `CourierSearchJob` henüz her kaydın trace'ine devam etmiyor. `DltReplayer` mesajı geri yazarken `traceparent` başlığını kopyalamıyor. İkisi de aynı yöntemle kapatılabilir.
