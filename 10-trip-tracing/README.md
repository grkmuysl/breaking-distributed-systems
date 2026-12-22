# 10 · Trip Tracing (uçtan uca gözlemlenebilirlik)

P8'deki seyahat saga'sının (uçuş + otel + araç + ödeme) kopyası, bu kez gözlemlenebilir. Soru şu: bir seyahat yavaşladığında ya da geri döndüğünde, kodu okumadan, sadece trace, log ve metriklere bakarak ne olduğunu bulabilir miyim?

P7'de "bir rezervasyonun hikâyesini takip etmek için üç servisin logunu birleştirmem gerekti" demiştim. Bu proje o sorunun cevabı.

**Konular:** OpenTelemetry, trace context'in Kafka header'ıyla taşınması, outbox'ta kopan trace, `traceId` ile `sagaId` farkı, Prometheus + Grafana, consumer lag

> **Sadeleştirme:** Dört servis ve orkestratör P8'deki gibi tek uygulamada. Bu yüzden Jaeger'da "Services: 1" görünüyor; gerçek mikroservislerde her biri ayrı bir isim olurdu.

## Çalıştırma

Testler için Docker açık olmalı; container'ları Testcontainers başlatıyor.

```bash
./mvnw test                          # hepsi
./mvnw test -Dtest=TracingTest       # tek bir sınıf
```

Uygulamayı Jaeger, Prometheus ve Grafana ile çalıştırmak için (repo kökünden):

```bash
docker compose -f docker/kafka.yaml up -d
docker compose -f docker/jaeger.yaml up -d
cd 10-trip-tracing/monitoring && docker compose up -d && cd ..
./mvnw spring-boot:run -Dspring-boot.run.arguments=--car.availability=0.8
```

```bash
for i in $(seq 1 300); do curl -s -o /dev/null -X POST "localhost:8088/trips?userId=u$i"; sleep 0.2; done
```

| Ne | Nerede |
|---|---|
| Uygulama | http://localhost:8088 (`POST /trips?userId=...`) |
| Jaeger (trace'ler) | http://localhost:16686 |
| Grafana (pano) | http://localhost:3000/d/trip-saga |
| Prometheus | http://localhost:9090/targets (`trip-tracing` **UP** olmalı) |

`car.availability=0.8`, %20 ihtimalle araç bulunamaması demek. Panoda telafiyi görmek için.

## P8'e göre ne eklendi?

```
api/TripController            ← POST /trips: trace burada başlıyor
messaging/OutboxEvent         ← + traceparent sütunu
messaging/Messaging           ← outbox'a yazarken o anki trace'i de yazıyor
messaging/OutboxPublisher     ← gönderirken o trace'e geri dönüyor
messaging/SagaIdLogging       ← Kafka mesajı işlenirken loglara sagaId
orchestrator/SagaMetrics      ← saga süresi, sonucu ve timeout sayısı
monitoring/                   ← Prometheus + Grafana ve hazır pano
```

## 1. Tracing: outbox trace'i koparıyordu

Spring Kafka trace kimliğini (`traceparent`) mesaj header'ına **gönderme anındaki** trace'ten yazıyor ve alan taraf aynı trace'e devam ediyor. Ama biz mesajı doğrudan göndermiyoruz: önce outbox tablosuna yazıyoruz, 100 ms sonra başka bir thread'deki publisher gönderiyor. O an müşterinin HTTP isteği çoktan bitmiş oluyor.

`TracingTest` tek bir seyahati HTTP ile başlatıp biten span'leri bellekte topluyor:

| | Bir seyahat için trace sayısı |
|---|---|
| Sadece OpenTelemetry'yi açınca | **9** (HTTP isteği ayrı, her Kafka mesajı ayrı) ❌ |
| `traceparent`'ı outbox satırına yazıp publisher'da devam edince | **1** ✅ |

```
trace 8818d68a
  http post /trips
    outbox publish
      trip-commands send
        trip-commands process [flight]
          outbox publish
            trip-replies send
              trip-replies process [orchestrator]
                outbox publish
                  trip-commands send
                    trip-commands process [hotel]
                      ... (araç, ödeme)
        trip-commands process [hotel]     ← bana değil, atıyor
        trip-commands process [car]       ← bana değil, atıyor
        trip-commands process [payment]   ← bana değil, atıyor
```

Outbox'ın gizli bedeli bu: kayıp mesajı çözdü ama trace'i kopardı, kimliği elle taşımak gerekti.

Trace'in gösterdiği bir şey de logda hiç görünmüyordu: her komutu **dört servis birden** alıyor, üçü ilk satırda atıyor. Hepsi aynı topic'i dinlediği için.

Jaeger'da görebilmek için iki ayar daha gerekti:
- `management.observations.enable.tasks.scheduled=false`: publisher 100 ms'de bir boş bir trace açıp Jaeger'ı binlerce anlamsız trace ile dolduruyordu.
- `server.port=8088`: 8080 makinede başka bir container'da kullanılıyor.

## 2. Zaman nereye gidiyor?

Jaeger'da her span birkaç milisaniye, ama bütün seyahat ~1 saniye. Span'lerin arasında boşluklar var.

| | Publisher her 100 ms | Publisher her 10 ms |
|---|---|---|
| Bütün seyahat | **~1,1 sn** | **~0,4 sn** |
| Servislerin asıl işi (`process` span'leri) | ~0,2 sn | ~0,1 sn |
| Outbox tablosunda bekleme (8 mesajın toplamı) | **~680 ms** | ~40 ms |

Zamanın çoğu işte değil **beklemede** geçiyor, en büyük bekleme de outbox: her mesaj publisher'ın bir sonraki turunu bekliyor (ortalama ~85 ms). Kalanı Kafka yolculuğu. Sayılar çalıştırmadan çalıştırmaya değişiyor (aynı ayarla 0,77 sn de gördüm), ama tablo aynı kalıyor.

Seçenekler: aralığı kısaltmak (bedeli: iş yokken de saniyede 100 sorgu), CDC (P5'te ayarlanınca ~23 ms) ya da böyle bırakmak. Asıl ders: tracing olmadan "Kafka yavaş" diye tahmin ederdim, trace zamanın span'lerin **içinde değil arasında** geçtiğini gösterdi.

## 3. Loglar: `traceId` ile `sagaId` aynı şey değil

Her log satırında ikisi de var: `[<traceId> <sagaId>]`. `sagaId`'yi MDC'ye üç yerde koyuyorum: Kafka mesajı işlenirken (mesajın key'i zaten `tripId`), `start()`'ta ve timeout job'ında.

`LogStoryTest`: otel susuyor, alice'in seyahati timeout olup geri dönüyor; aynı anda bob da çalışıyor.

```
=== search by traceId d027352b: 5 lines
  [d027352b e1dfbfdb] [orchestrator] trip started for alice
  [d027352b e1dfbfdb] [orchestrator] → RESERVE FLIGHT
  [d027352b e1dfbfdb] [FLIGHT] → RESERVE OK
  [d027352b e1dfbfdb] [orchestrator] → RESERVE HOTEL
  [d027352b e1dfbfdb] [HOTEL] → RESERVE OK

=== search by sagaId e1dfbfdb: 10 lines
  [d027352b e1dfbfdb] [orchestrator] trip started for alice
  [d027352b e1dfbfdb] [orchestrator] → RESERVE FLIGHT
  [d027352b e1dfbfdb] [FLIGHT] → RESERVE OK
  [d027352b e1dfbfdb] [orchestrator] → RESERVE HOTEL
  [-------- e1dfbfdb] [orchestrator] HOTEL did not answer in 2000 ms
  [-------- e1dfbfdb] [orchestrator] → CANCEL HOTEL
  [d027352b e1dfbfdb] [HOTEL] → RESERVE OK
  [0efe7883 e1dfbfdb] [HOTEL] → CANCEL OK
  [0efe7883 e1dfbfdb] [orchestrator] → CANCEL FLIGHT
  [0efe7883 e1dfbfdb] [FLIGHT] → CANCEL OK
```

Bir saga birden fazla trace'ten oluşuyor: müşterinin isteği (`d027352b`), hiçbir isteğe ait olmayan timeout job'ı (`--------`) ve timeout'un başlattığı iptal zinciri (`0efe7883`). traceId "bu telefon görüşmesi", sagaId "müşterinin dosyası". Bütün hikâye için sagaId ile aranıyor, bir parçayı zaman çizelgesinde açmak için traceId ile.

P8'deki "cevap yok = bilmiyorum" dersi de logda görünüyor: otel geri gelince eski komutla odayı ayırıyor, 3 ms sonra da iptal ediyor.

## 4. Metrikler ve pano

| Metrik | Ne söylüyor? |
|---|---|
| `saga_duration_seconds{outcome}` (timer) | Kaç saga bitti, ne kadar sürdü; `completed` mı `failed` mı |
| `saga_timeouts_total{step}` (counter) | Hangi servis kaç kez sustu |
| `kafka_consumer_fetch_manager_records_lag_max` | Consumer ne kadar geride; Spring Kafka kendisi yayınlıyor |

Telafi oranı ayrı bir metrik değil, PromQL'de `failed / (completed + failed)`.

Dakikada ~300 seyahat ve %20 araç yokluğuyla pano:

| Panel | Değer |
|---|---|
| Biten saga / dakika | ~200 tamamlanan, ~50 geri dönen |
| Telafi oranı | %17–26 (ayar %20) |
| Saga süresi p95 | tamamlanan ~1,4 sn, geri dönen ~1,75 sn |
| Consumer lag | 0 |

**Geri dönenler neden daha uzun sürüyor?** Ödemeye hiç ulaşmıyorlar ama ileri gittikleri yolu geri yürüyorlar: `CANCEL HOTEL` ve `CANCEL FLIGHT`. Tamamlanan seyahat 8 mesaj, araçta geri dönen 10 mesaj. Fazladan iki gidiş-dönüş, ölçülen ~170 ms'lik geçiş süresiyle ~0,35 sn ediyor; fark da tam bu. Başarısız işler hızlı bitmiyor.

**Türkçe `I` bug'ı:** ilk çalıştırmada etiket `outcome="faıled"` çıktı. `"FAILED".toLowerCase()` makinenin diline göre küçültüyor, Türkçede `I`'nın küçüğü `ı`. Panoda "failed" araması hiçbir şey bulamazdı. Çözüm `toLowerCase(Locale.ROOT)`.

**Log formatında kaybolan boşluk:** `logging.pattern.correlation`'ın sonundaki boşluğu IntelliJ kaydederken sildi ve `]` logger adına yapıştı. Boşluk `\u0020` olarak yazıldı.

## Bilinen sınırlar

- **DLT paneli yok.** Roadmap DLT'ye düşen mesaj sayısını da istiyor, ama P8'de DLT yok. P6'daki `DeadLetterPublishingRecoverer` eklenirse DLT'ye gönderilen her mesaj için bir counter artırılarak panoya eklenebilir.
- **Timeout'tan sonraki iptal yeni bir trace başlatıyor.** Saga'nın ilk `traceparent`'ını `trip_sagas` tablosunda tutup timeout job'ında ona dönmek mümkün; bilerek yapmadım, çünkü "bir saga birden fazla trace olabilir" dersini görünür kılıyor.
- **Metrik transaction içinde yazılıyor.** `@Version` çakışmasında transaction geri alınıp tekrar denenirse aynı saga iki kez sayılabilir. Commit'ten sonra yazmak (`TransactionSynchronization.afterCommit`) daha doğru olurdu.
- **Örnekleme %100.** Yerelde sorun değil; gerçek trafikte her isteği izlemek pahalı, genelde bir oran seçilir.
- **Grafana girişsiz ve admin.** Sadece yerel deneme için.
- **Tatbikat yapılmadı.** Roadmap'in "birisi gizlice bir arıza yaratsın, sadece panolarla bul" adımı sonraya kaldı.
