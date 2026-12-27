# 11 · Food Ordering (bitirme projesi)

Beş servisli bir yemek sipariş platformu: müşteri sipariş verir, para bloke edilir, restoran onaylar, para tahsil edilir, kurye atanır, yemek teslim edilir. Soru şu: **herhangi bir servis ya da Kafka herhangi bir anda ölse de para iki kez çekilmez, hiçbir sipariş yarıda kalmaz** diyebilir miyim, ve bunu nasıl kanıtlarım?

**Konular:** orkestrasyonlu saga, transactional outbox, inbox, şartlı durum geçişleri, zaman aşımı ve tekrar deneme, idempotency anahtarları (bankaya ve istemciden), dead letter topic, menü kopyası, uçtan uca tracing, Testcontainers ile gerçek çöküş testleri, tutarlılık denetimi

| Belge | İçerik |
|---|---|
| [`docs/DESIGN.md`](docs/DESIGN.md) | Akış, hata senaryoları, veri sahipliği, değişmez kurallar (D1–D7) |
| [`docs/adr/`](docs/adr/README.md) | Her önemli kararın bağlamı, alternatifleri ve bedeli (9 ADR) |
| [`docs/blog/`](docs/blog/why-the-outbox-is-not-exactly-once.md) | *Why the outbox is not exactly-once* (İngilizce yazı) |

## Çalıştırma

Docker açık olmalı; Postgres, Kafka ve servis container'larını Testcontainers başlatıyor.

```bash
./mvnw verify                                   # hepsi: servis testleri + sistem testleri (~10 dk)
./mvnw test -pl order-service -am               # tek servisin testleri
./mvnw test -pl order-service -am -Dtest=OrderIdempotencyTest -Dsurefire.failIfNoSpecifiedTests=false
```

Sistem testleri servislerin jar'larından Docker imajı ürettiği için önce paketleme gerekir:

```bash
./mvnw package -DskipTests
./mvnw verify -pl system-tests -Dit.test=ChaosIT
./mvnw verify -pl system-tests -Dit.test=ChaosIT -Dchaos.seed=5561281286779654916   # bir kaos planını tekrarla
```

Yarıda kalan bir derlemeye `-rf` ile devam etmek ortak `messaging` modülünü atlar ve derleme bozulur. Tek bir modülü çalıştırmak için `-pl <modül> -am` kullanılmalı.

## Mimari

```
                 POST /orders
                      │
                ┌─────▼─────┐  payment.commands   ┌──────────┐   HTTP + Idempotency-Key   ┌───────┐
                │           ├────────────────────►│ payment  ├───────────────────────────►│ banka │
                │           │◄────────────────────┤          │                            └───────┘
                │           │  payment.events     └──────────┘
                │   order   │  restaurant.commands┌────────────┐
                │  (şef)    ├────────────────────►│ restaurant │◄── tablet: kabul / ret
                │           │◄────────────────────┤            ├──┐
                │           │  restaurant.events  └────────────┘  │ restaurant.menu (sıkıştırılmış)
                │           │◄────────────────────────────────────┘ → order'daki menü kopyası
                │           │  courier.commands   ┌──────────┐
                │           ├────────────────────►│ courier  │◄── kurye: teslim ettim
                │           │◄────────────────────┤          │
                └─────┬─────┘  courier.events     └──────────┘
                      │ order.events
                ┌─────▼────────┐
                │ notification │──► SMS/push sağlayıcısı (başarısızsa tekrar, sonra DLT)
                └──────────────┘
```

| Servis | Port | Sahibi olduğu veri |
|---|---|---|
| `order` | 8081 | Sipariş durumu, satırların anlık görüntüsü, saatler, menü kopyası |
| `payment` | 8082 | Ödeme kaydı (bloke, tahsil, iade) |
| `restaurant` | 8083 | Menü, güncel fiyat, fişler |
| `courier` | 8084 | Kuryeler, teslimatlar |
| `notification` | 8085 | Müşteriye hangi aşamanın söylendiği |

Her servisin kendi Postgres veritabanı var; hiçbiri başkasınınkine bağlanmıyor. `messaging` modülü beşinin ortak kodu: `Outbox`, `OutboxRelay`, `Inbox`, `TraceContexts`.

Bir sipariş sırasıyla şu durumlardan geçer: ödeme bekleniyor (`PAYMENT_PENDING`), restoran bekleniyor (`AWAITING_RESTAURANT`), restoran kabul etti (`ACCEPTED`), kurye atandı (`COURIER_ASSIGNED`) ve teslim edildi (`DELIVERED`). Bekleme içeren her adımdan iptale (`CANCELLED`) giden bir yol var. Restoran kabul ettikten sonra müşteri iptal edemez; yalnızca kurye bulunamazsa sistem iptal eder ve parayı iade eder.

## Desenler: neden burada?

### Orkestrasyonlu saga ([ADR 0001](docs/adr/0001-orchestration-saga.md))
Dört servisi kapsayan bir veritabanı işlemi yok; adımlar başarısız olunca öncekiler telafi edilmeli. Burada asıl zorluk **zaman**: restoran 5 dakika susarsa, kurye 30 dakikada bulunamazsa birinin "vazgeçiyoruz" demesi gerekiyor. Bu kararı ve saatleri tek bir yerin (`order`) tutması, "bu sipariş hangi adımda?" sorusuna tek bir cevap veriyor. Bildirimler ise koreografi: kimse onları beklemiyor, SMS sağlayıcısının çöküşü siparişi durdurmamalı.

### Transactional outbox ([ADR 0002](docs/adr/0002-transactional-outbox.md))
Her adım hem veritabanını değiştiriyor hem mesaj gönderiyor. Restoran reddedince sipariş `CANCELLED` olup `ReleasePayment` kaybolursa müşterinin parası sonsuza kadar bloke kalır. Outbox ile durum değişikliği ve gönderilecek mesaj aynı veritabanı işleminde yazılıyor; `Outbox.add` bir işlemin dışında çağrılırsa hata fırlatıyor. Bedeli şu: mesaj kaybolmuyor, ama **birden fazla kez gönderilebiliyor**.

### Inbox ([ADR 0003](docs/adr/0003-inbox-business-key.md))
Outbox'ın tekrarları ve Kafka'nın "en az bir kez" teslimi yüzünden her dinleyici aynı mesajı iki kez alabilir. `CapturePayment` iki kez işlenirse müşteriden iki kez para çekilir. Inbox anahtarı rastgele bir mesaj kimliği değil `tür:siparişId`: aynı iş olayı yeni bir kimlikle tekrar yayınlansa da tanınıyor.

### Şartlı durum geçişleri ([ADR 0004](docs/adr/0004-conditional-state-transitions.md))
Restoranın kabulü ile zaman aşımı aynı anda gelebilir. Bu yüzden her durum geçişi `UPDATE ... WHERE status = <beklenen>` şeklinde yazılıyor. Sorgu 1 satır değiştirdiyse yarışı bu işlem kazanmış demektir ve gerekli telafi komutları da aynı işlemde yazılıyor. 0 satır değiştiyse diğer taraf daha önce davranmıştır ve hiçbir şey yapılmıyor. Kurye atamasında ise teslimat satırı `FOR UPDATE` ile kilitleniyor; böylece atama, iptal ve teslim aynı satır üzerinde sırayla çalışıyor.

### Zaman aşımı = bilinmiyor, tekrar deneme ([ADR 0005](docs/adr/0005-timeout-means-unknown.md))
Bankadan 2 sn'de cevap gelmezse para bloke edilmiş de olabilir, edilmemiş de. Payment bankayı çağırmadan **önce** ödemeyi `PENDING` olarak yazıyor, bankayı işlem dışında çağırıyor ve her isteğe siparişten türeyen bir anahtar koyuyor (`authorize-<siparişId>`). Payment çökse bile `PendingPaymentJob` bankaya aynı anahtarla tekrar soruyor ve denemeler arasındaki bekleme her seferinde ikiye katlanıyor. 2 dakika içinde sonuç alınamazsa job vazgeçiyor ve bankaya koşulsuz olarak "blokeyi kaldır" diyor. Tahsilat ve iade için ise bir son tarih yok: banka onaylayana kadar denemeye devam ediliyor.

### Bankaya giden idempotency anahtarı
Anahtar rastgele değil siparişten türüyor, çünkü tekrar deneme başka bir süreçten (yeniden açılan payment, `PendingPaymentJob`) gelebilir ve ilk denemenin anahtarını bilmesi gerekir. `BankCrashIT`'te anahtarı rastgele yapınca bankada aynı sipariş için **2 bloke** oluştu.

### İstemciden gelen idempotency anahtarı ([ADR 0007](docs/adr/0007-client-idempotency-key.md))
İçerideki her mekanizma siparişId'den türüyor, ama siparişId'yi üreten `POST /orders` isteğinin kendisi tekrar denenirse yeni bir sipariş ve yeni bir bloke doğuyor. Uygulama her "Sipariş ver" basışı için bir anahtar üretiyor ve tekrar denemelerde aynısını gönderiyor. Anahtar, `(customer_id, idempotency_key)` çifti üzerinde benzersiz. Aynı anda gelen iki istekten ikincisini uygulama kodu değil, veritabanının benzersizlik kısıtı durduruyor. Aynı anahtar farklı bir sepetle gelirse istek 422 ile reddediliyor.

### Dead letter topic (notification)
SMS sağlayıcısı geçici olarak çökerse mesaj 5 dakika boyunca, 1 saniyeden 30 saniyeye kadar artan aralıklarla tekrar deneniyor; sonra `order.events-dlt` topic'ine park ediliyor. Okunamayan (bozuk) mesaj hiç beklemeden DLT'ye gidiyor. `DltReplayer` park edilenleri geri yazıyor; inbox, sağlayıcı anahtarı ve aşama kontrolü sayesinde bu güvenli.

### Menü kopyası ve fiyat anlık görüntüsü ([ADR 0006](docs/adr/0006-menu-copy-and-price-snapshot.md))
Fiyatın sahibi restoran, ama bloke edilecek tutarı order hesaplamalı ve müşterinin söylediği fiyata güvenemez. Restoran menüyü sıkıştırılmış bir topic'e yazıyor, order kendi kopyasını tutuyor. Müşterinin gördüğü toplam, order'ın hesapladığı toplamla tutmazsa istek 409 `PRICE_CHANGED` ile reddediliyor. Sipariş satırları ürün adı ve fiyatıyla birlikte siparişe kopyalanıyor; böylece fiyat sonradan değişse de sipariş anlaşılan fiyatla kalıyor.

### Tracing ([ADR 0008](docs/adr/0008-trace-through-outbox.md))
Mesajı müşterinin isteğinden sonra başka bir iş parçacığı gönderdiği için `traceparent` outbox satırında saklanıyor. Sipariş de kendi `traceparent`'ını tutuyor: zaman aşımı işi iptali o siparişin trace'inin devamı olarak işliyor, 5 dakika sonra bile.

## Testler

| Modül | Test | Ne kanıtlıyor? |
|---|---|---|
| order | 43 | Saga adımları, zaman aşımları, yarışlar, fiyat, outbox, Kafka kesintisi, tracing, istemci idempotency |
| payment | 14 | Yavaş banka, tekrar deneme, vazgeçme, eşzamanlı çift komut, tahsilat ve iade |
| restaurant | 18 | Fiş kararları, menü ve fiyat toleransı, iptal |
| courier | 16 | Atama yarışları, arama işi, iptal ve teslim |
| notification | 12 | Tekrar deneme, DLT, yeniden oynatma, bayat olay |
| system-tests | 6 | Gerçek container'larla uçtan uca ve çöküşler |

### Sistem testleri ([ADR 0009](docs/adr/0009-system-tests-real-crashes.md))

Beş servis kendi Docker imajlarıyla, Postgres ve Kafka ile birlikte ayağa kalkıyor. Banka, testin içinde çalışan küçük bir HTTP sunucusu (`FakeBank`). Bir servis `docker kill` ile (SIGKILL) öldürülüyor ve aynı container `docker start` ile yeniden başlatılıyor.

| Test | Senaryo | Kanıt |
|---|---|---|
| `SystemSmokeIT` | Mutlu yol: menü → sipariş → kabul → kurye → teslim | Beş servis birlikte çalışıyor |
| `PaymentCrashIT` | Banka cevap verirken payment ölüyor | Ödeme `PENDING` kalmıyor, sonuçlanıyor |
| `BankCrashIT` | Banka işlemi yapıyor ama cevabı donduruyor, payment ölüyor | Bankada tek bloke (anahtar rastgele olunca 2) |
| `KafkaCrashIT` | Sipariş akarken Kafka ölüyor | Outbox bekliyor, Kafka dönünce akış tamamlanıyor |
| `AuditIT` | Dış denetçinin kendisi | D1–D7 sağlıklı sistemde boş |
| `ChaosIT` | 24 sipariş, 6 rastgele öldürme (Kafka en az bir kez) | Her sipariş beklenen son durumda, D1–D7 ihlali yok, her siparişe en fazla 1 bloke |

`ChaosIT` her çalıştırmada farklı bir plan üretir ve seed'ini loglar. Bir çalıştırmadan:

```
CHAOS +0,0s seed=4937692400490434925 (tekrar için: -Dchaos.seed=4937692400490434925)
CHAOS +0,0s senaryolar=[DELIVERED, DELIVERED, DELIVERED, IGNORED, DELIVERED, REJECTED, ...]
CHAOS +0,0s öldürmeler=[5653ms bekle, payment-service, 1176ms bekle, kafka, 4598ms bekle, notification-service,
                        5185ms bekle, payment-service, 2278ms bekle, courier-service, 4674ms bekle, order-service]
CHAOS +5,7s KILL payment-service
...
CHAOS +52,2s RESTARTED order-service
CHAOS +121,8s tamam: 24 sipariş, 6 çöküş, ihlal yok
```

### Kaos testinin bulduğu hata

İlk çalıştırmalardan biri kırmızıydı: teslim edilmesi gereken bir sipariş iptal olmuştu. Aynı seed ile hatayı tekrar ürettim. Sebebi kodda değil Kafka'nın ayarındaydı:

1. Restoran SIGKILL ile öldü. Ölü bir tüketici gruptan "ayrılıyorum" diyemez, Kafka onu `session.timeout.ms` (varsayılan **45 sn**) kadar bekledi.
2. Yeniden başlayan restoran partition'larını ancak **~80 sn** sonra aldı. Bu sürede komutlar Kafka'da bekledi.
3. Sistem testlerinde restoran süresi 90 sn. Fiş açıldıktan 1 sn sonra süre doldu ve order siparişi iptal etti.

Saga doğru davrandı: süre dolmuştu, iptal etti ve parayı serbest bıraktı. Hiçbir kural bozulmadı, ama müşteri yemeğini alamadı. `session.timeout.ms`'i 6 sn'ye indirince aynı seed ve yeni seed'ler yeşil geçti. Üretimdeki karşılığı: statik üyelik (`group.instance.id`) ya da kısa session timeout, ve **zaman aşımlarını altyapının en kötü toparlanma süresinden uzun tutmak**.

## Tutarlılık denetimi

[`DESIGN.md`](docs/DESIGN.md) bölüm 5'teki kuralların her biri bir sorgu; sağlıklı bir sistemde sonuç **boş**.

- **D1–D3** tek servisin verisiyle kontrol edilebiliyor. Her servisin kendi `ConsistencyAudit` sınıfı var.
- **D4–D7** iki servisi karşılaştırıyor (ör. "iptal edilmiş siparişin parası tutulmuş kalmaz"). Servisler birbirinin veritabanını göremez. `system-tests/ConsistencyAuditor` hepsini dışarıdan okuyor ve eşleştirmeyi kendisi yapıyor.

Sistem sonunda tutarlı: bir sipariş iptal edildiği anda blokesi henüz kaldırılmamış olabilir. Veritabanları sırayla okunduğu için tek bir okuma yanlış alarm verebilir. Bu yüzden test edilen iddia **"sistem durulduğunda ihlal kalmıyor"**: denetim ihlaller sıfırlanana kadar tekrarlanıyor, en uzun zaman aşımı zincirinden uzun bir sürede sıfırlanmazsa kural bozulmuş demek.

## Bilinen sınırlar

- **Tek Kafka broker'ı var ve topic'ler tek kopyalı (`replicas(1)`).** Relay, Kafka "aldım" dediği anda mesajı unutuyor; broker'ın diski kaybolursa mesaj da kaybolur. Üretimde replikasyon faktörü 3, `acks=all` ve `min.insync.replicas=2` kullanılmalı.
- **`docker kill` süreç çöküşünü kanıtlıyor, makine çöküşünü değil.** İşletim sisteminin sayfa önbelleği hayatta kalıyor; fsync edilmemiş veri kaybı test edilmedi.
- **Kimlik doğrulama yok.** `customerId` istek gövdesinden geliyor ve `GET /orders/{id}` herkese açık. Müşteri kapsamlı idempotency anahtarı, kendini başka bir müşteri olarak tanıtan birini durdurmaz.
- **Veritabanı şeması `ddl-auto` ile oluşturuluyor:** servis testlerinde `create-drop`, sistem testlerinde `update`. Üretimde Flyway gibi sürümlü migration'lar gerekir.
- **Tablolar temizlenmiyor:** outbox'taki gönderilmiş satırlar, `processed_messages` ve idempotency anahtarları sonsuza kadar büyüyor.
- **Her serviste tek bir relay çalışıyor.** Birden fazla relay çalıştırmak için outbox satırlarını `FOR UPDATE SKIP LOCKED` ile paylaştırmak gerekir.
- **Statik üyelik yok.** Sistem testleri kısa `session.timeout.ms` ile çalışıyor; servislerin varsayılanı hâlâ 45 sn.
- **Tracing'de boşluklar var:** `PendingPaymentJob` ve `CourierSearchJob`, işledikleri kaydın trace'ine devam etmiyor; `DltReplayer` da mesajı geri yazarken `traceparent`'ı kopyalamıyor.
- **Kaos seed'i senaryoyu tekrarlıyor, iş parçacıklarının sırasını değil.** Tam tekrar için deterministik simülasyon gerekir.

## Öğrendiklerim

- **Her yeni bağlantı noktası bir tekrar kaynağı.** Outbox mesajı tekrar gönderiyor, Kafka tekrar teslim ediyor, payment bankaya tekrar soruyor, uygulama siparişi tekrar gönderiyor. Her birinin karşısında ayrı bir idempotency mekanizması var: inbox, şartlı UPDATE, banka anahtarı, istemci anahtarı. Biri eksik olunca para iki kez çekiliyor.
- **İdempotency anahtarı yeniden üretilebilir olmalı.** Rastgele anahtar, çöküşten sonra gelen tekrar denemede bilinmiyor. Banka testinde bu tek değişiklik 1 blokeyi 2'ye çıkardı.
- **"Var mı diye bak, yoksa yaz" yaklaşımı yarışı kaybediyor.** Aynı anda gelen iki isteğin ikisi de "yok" görüyor. Asıl korumayı veritabanı kısıtı sağlıyor; uygulamadaki kontrol yalnızca sık görülen durumu hızlandıran bir kısa yol.
- **Zaman aşımı bir cevap değil.** "Bilmiyorum"u kaydetmek, aynı anahtarla tekrar sormak ve sonunda koşulsuz telafi etmek gerekiyor.
- **Saga'nın zaman aşımları altyapının toparlanma süresinden uzun olmalı.** Kaos testindeki hatanın kodla ilgisi yoktu: Kafka'nın ölü tüketiciyi fark etme süresi, restoranın cevap süresini yiyordu.
- **Dağıtık bir sistemin doğruluğu tek bir okumayla ölçülmüyor.** Sonunda tutarlı bir sistemde test edilebilir iddia "durulunca ihlal kalmıyor"; "sonunda"nın da en uzun zaman aşımı zincirinden türeyen bir sınırı olmalı.
- **Kırmızı bir kaos testi tekrarlanamıyorsa işe yaramaz.** Bütün rastgeleliği tek bir seed'den, test başlamadan üretmek bulunan hatayı aynı planla tekrar çalıştırmayı mümkün kıldı.
