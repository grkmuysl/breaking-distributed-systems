# 10 · Trip Tracing (uçtan uca gözlemlenebilirlik)

08 · Trip Booking'deki seyahat saga'sının (uçuş, otel, araç ve ödeme) bir kopyası, bu kez gözlemlenebilir hale getirilmiş hali. Soru şu: bir seyahat yavaşladığında ya da geri döndüğünde, kodu okumadan, yalnızca trace, log ve metriklere bakarak ne olduğunu bulabilir miyim?

Otel rezervasyonu projesinde bir rezervasyonun hikâyesini takip etmek için üç servisin logunu elle birleştirmem gerekmişti. Bu proje o sorunun cevabı.

**Konular:** OpenTelemetry, trace context'in Kafka header'ıyla taşınması, outbox'ta kopan trace, `traceId` ile `sagaId` farkı, Prometheus + Grafana, consumer lag

> **Sadeleştirme:** Dört servis ve orkestratör tek bir uygulamanın içinde. Bu yüzden Jaeger'da "Services: 1" görünüyor; gerçek mikroservislerde her biri ayrı bir isimle görünürdü.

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

`car.availability=0.8`, %20 ihtimalle araç bulunamaması demek. Bu ayar, panoda telafi edilen sagaları da görebilmek için.

## Seyahat saga'sına ne eklendi?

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

Spring Kafka, trace kimliğini (`traceparent`) mesaj header'ına **gönderme anında** etkin olan trace'ten alıp yazıyor ve mesajı alan taraf aynı trace'e devam ediyor. Ama biz mesajı doğrudan göndermiyoruz: önce outbox tablosuna yazıyoruz, ~100 ms sonra başka bir thread'deki publisher onu gönderiyor. O anda müşterinin HTTP isteği çoktan bitmiş oluyor, yani publisher'ın elinde devam edilecek bir trace yok.

`TracingTest` tek bir seyahati HTTP ile başlatıyor ve biten span'leri bellekte topluyor:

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

Outbox'ın gizli bedeli bu: mesaj kaybını çözdü ama trace'i kopardı ve trace kimliğini outbox satırında elle taşımak gerekti.

Trace, logda hiç görünmeyen bir şeyi de gösterdi: her komutu **dört servis birden** alıyor ve üçü onu ilk satırda "bana değil" diye atıyor. Sebebi, dört servisin de aynı topic'i dinlemesi.

Jaeger'da görebilmek için iki ayar daha gerekti:
- `management.observations.enable.tasks.scheduled=false`: Bu ayar olmadan publisher her 100 ms'de bir boş bir trace açıyor ve Jaeger'ı binlerce anlamsız trace ile dolduruyordu.
- `server.port=8088`: 8080 portu makinemde başka bir container tarafından kullanılıyor.

## 2. Zaman nereye gidiyor?

Jaeger'da her span birkaç milisaniye sürüyor, ama seyahatin tamamı ~1 saniye. Demek ki zaman span'lerin içinde değil, aralarındaki boşluklarda geçiyor.

| | Publisher her 100 ms | Publisher her 10 ms |
|---|---|---|
| Bütün seyahat | **~1,1 sn** | **~0,4 sn** |
| Servislerin asıl işi (`process` span'leri) | ~0,2 sn | ~0,1 sn |
| Outbox tablosunda bekleme (8 mesajın toplamı) | **~680 ms** | ~40 ms |

Zamanın çoğu işte değil **beklemede** geçiyor ve en büyük bekleme outbox'ta: her mesaj publisher'ın bir sonraki turunu bekliyor (ortalama ~85 ms). Kalan süre mesajların Kafka üzerinden yolculuğu. Sayılar çalıştırmadan çalıştırmaya değişiyor (aynı ayarla 0,77 sn de gördüm), ama tablonun gösterdiği sonuç aynı kalıyor.

Üç seçenek var. Publisher aralığını kısaltmak; bedeli, iş yokken de saniyede 100 sorgu atmak. Polling yerine veritabanının değişiklik günlüğünü okuyan CDC'ye geçmek; outbox projesinde ayarlanmış Debezium ~23 ms gecikme vermişti. Ya da gecikmeyi kabul edip böyle bırakmak. Asıl ders şu: tracing olmasaydı "Kafka yavaş" diye tahmin ederdim; trace, zamanın span'lerin **içinde değil arasında** geçtiğini gösterdi.

## 3. Loglar: `traceId` ile `sagaId` aynı şey değil

Her log satırında ikisi de yazıyor: `[<traceId> <sagaId>]`. `sagaId`'yi log bağlamına (MDC) üç yerde koyuyorum: Kafka mesajı işlenirken (mesajın key'i zaten `tripId`), saga başlatılırken (`start()`) ve timeout job'ında.

`LogStoryTest` senaryosu: otel servisi cevap vermiyor, Alice'in seyahati timeout olup geri dönüyor; aynı anda Bob'un seyahati de çalışıyor.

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

Bir saga birden fazla trace'ten oluşuyor: müşterinin isteği (`d027352b`), hiçbir isteğe ait olmayan timeout job'ı (`--------`) ve timeout'un başlattığı iptal zinciri (`0efe7883`). Bir benzetmeyle traceId "bu telefon görüşmesi", sagaId ise "müşterinin dosyası". Bütün hikâyeyi görmek için sagaId ile, tek bir parçayı zaman çizelgesinde açmak için traceId ile arama yapılıyor.

"Cevap gelmemesi 'olmadı' değil 'bilmiyorum' demektir" dersi de logda görünüyor: otel geri gelince bekleyen eski komutla odayı ayırıyor ve 3 ms sonra gelen iptal komutuyla odayı geri veriyor.

## 4. Metrikler ve pano

| Metrik | Ne söylüyor? |
|---|---|
| `saga_duration_seconds{outcome}` (timer) | Kaç saga bitti, ne kadar sürdü; `completed` mı `failed` mı |
| `saga_timeouts_total{step}` (counter) | Hangi servis kaç kez sustu |
| `kafka_consumer_fetch_manager_records_lag_max` | Consumer ne kadar geride; Spring Kafka kendisi yayınlıyor |

Telafi oranı ayrı bir metrik değil; PromQL'de `failed / (completed + failed)` olarak hesaplanıyor.

Dakikada ~300 seyahat ve %20 araç bulunamama ihtimaliyle panonun gösterdiği değerler:

| Panel | Değer |
|---|---|
| Biten saga / dakika | ~200 tamamlanan, ~50 geri dönen |
| Telafi oranı | %17–26 (ayar %20) |
| Saga süresi p95 | tamamlanan ~1,4 sn, geri dönen ~1,75 sn |
| Consumer lag | 0 |

**Geri dönen sagalar neden daha uzun sürüyor?** Ödeme adımına hiç ulaşmıyorlar, ama ileri gittikleri yolu geri yürümek zorundalar: `CANCEL HOTEL` ve `CANCEL FLIGHT`. Tamamlanan bir seyahat 8 mesajla bitiyor, araçta geri dönen bir seyahat ise 10 mesaj gerektiriyor. Fazladan iki gidiş-dönüş, ölçülen ~170 ms'lik geçiş süresiyle ~0,35 sn ediyor ve aradaki fark da tam olarak bu. Başarısız işler hızlı bitmiyor.

**Türkçe `I` hatası:** İlk çalıştırmada metrik etiketi `outcome="faıled"` olarak çıktı. `"FAILED".toLowerCase()` makinenin diline göre küçük harfe çeviriyor ve Türkçede `I`'nın küçüğü `ı`. Panoda "failed" diye arama yapınca hiçbir şey bulunamazdı. Çözüm `toLowerCase(Locale.ROOT)` kullanmak.

**Log formatında kaybolan boşluk:** `logging.pattern.correlation` değerinin sonundaki boşluğu IntelliJ dosyayı kaydederken sildi ve `]` karakteri logger adına yapıştı. Bu yüzden boşluğu `\u0020` olarak yazdım.

## Bilinen sınırlar

- **DLT paneli yok.** Yol haritası, dead letter topic'e (DLT) düşen mesaj sayısının da panoda olmasını istiyor, ama bu saga'da DLT yok. Spring Kafka'nın `DeadLetterPublishingRecoverer`'ı eklenirse, DLT'ye gönderilen her mesaj için bir sayaç artırılarak panoya eklenebilir.
- **Timeout'tan sonraki iptal yeni bir trace başlatıyor.** Saga'nın ilk `traceparent`'ını `trip_sagas` tablosunda saklayıp timeout job'ında ona dönmek mümkün. Bunu bilerek yapmadım, çünkü bu hali "bir saga birden fazla trace'ten oluşabilir" dersini görünür kılıyor.
- **Metrik transaction'ın içinde yazılıyor.** `@Version` çakışmasında transaction geri alınıp tekrar denenirse aynı saga iki kez sayılabilir. Metriği commit'ten sonra yazmak (`TransactionSynchronization.afterCommit`) daha doğru olurdu.
- **Bütün istekler izleniyor (örnekleme %100).** Yerelde sorun değil, ama gerçek trafikte her isteği izlemek pahalı; genellikle bir örnekleme oranı seçilir.
- **Grafana'ya girişsiz, admin yetkisiyle erişiliyor.** Bu ayar yalnızca yerel deneme için.
- **Tatbikat yapılmadı.** Yol haritasındaki "birisi gizlice bir arıza yaratsın, sen yalnızca panolara bakarak bul" adımı sonraya kaldı.
