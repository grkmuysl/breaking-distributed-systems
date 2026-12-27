# 0009 · Sistem testleri gerçek container'ları SIGKILL ile öldürür, dış denetçiyle hüküm verir

**Durum:** kabul edildi

## Bağlam

Servis başına testler her servisi tek başına, sahte komşularla doğruluyor. Asıl iddia ise sistemin bütünü hakkında: **herhangi bir servis ya da Kafka herhangi bir anda ölse de para iki kez çekilmez, hiçbir sipariş yarıda kalmaz.** Bu iddiayı yalnızca gerçek süreçleri gerçekten öldürerek test edebiliriz.

## Karar

- `system-tests` modülü beş servisi Docker imajı olarak, Postgres ve Kafka ile birlikte Testcontainers'da başlatır. Banka, testin JVM'inde çalışan bir HTTP sunucusu (`FakeBank`); container'lar ona `host.testcontainers.internal` adresi üzerinden ulaşır.
- Çöküş `docker kill` (SIGKILL) ile yaratılır, böylece uygulama hiçbir kapanış kodu çalıştıramaz. Aynı container `docker start` ile geri gelir ve diski korunur. Verinin yeniden başlatmadan sonra silinmemesi için şema `create-drop` yerine `update` ile oluşturulur.
- Sonuca **dış bir denetçi** (`ConsistencyAuditor`) karar verir: her servisin veritabanını ayrı ayrı okur ve D1–D7 kurallarını test tarafında eşleştirerek kontrol eder. Veritabanları ayrı olduğu için SQL join kullanılamaz. Sıralı okumalar yanlış alarm verebileceği için tek bir okuma değil, **"sistem durulduğunda ihlal kalmıyor"** iddiası test edilir: denetim ihlaller sıfırlanana kadar tekrarlanır, belli bir sürede sıfırlanmazsa kural bozulmuştur.
- `ChaosIT`: 24 sipariş akarken (teslim, ret, cevap vermeyen restoran ve sessiz banka senaryoları) servisler rastgele anlarda 6 kez öldürülür; Kafka en az bir kez öldürülür. Bütün rastgele kararlar test başlamadan tek bir seed'den üretilir ve loglanır; `-Dchaos.seed=<seed>` aynı planı tekrar çalıştırır.
- Testlerin dakikalar içinde bitmesi için süreler kısaltılır: restoran süresi 90 sn, payment'ın vazgeçme süresi 45 sn, kurye arama aralığı 1 sn ve Kafka `session.timeout.ms` 6 sn.

## Alternatifler

- **`docker stop` (SIGTERM):** Uygulamaya düzgün kapanma şansı verir, bu yüzden gerçek çöküşleri (OOM killer, güç kesintisi) temsil etmez.
- **Toxiproxy ile ağ hataları:** Gecikme ve bağlantı kopması üzerinde daha ince ayar sağlar, ama süreç çöküşünü göstermez. İki yöntem birbirini tamamlar; burada süreç çöküşü seçildi.
- **Deterministik simülasyon** (FoundationDB ve TigerBeetle'ın yaptığı gibi): Aynı seed, iş parçacıklarının çalışma sırasını da aynen üretir. Bu Java/Spring/Kafka yığınında mümkün değil. Bizim seed'imiz senaryoyu tekrarlıyor, ama iş parçacıklarının tam sırasını değil.

## Sonuçlar

- Kaos testi ilk çalıştırmalarından birinde gerçek bir sorun buldu: Kafka'nın ölü tüketiciyi gruptan atması varsayılan `session.timeout.ms` (45 sn) kadar sürdüğü için restoran, yeniden başladıktan ~80 sn sonra partition'larını aldı. 90 sn'lik restoran süresi fiş açıldıktan 1 sn sonra doldu ve teslim edilmesi gereken sipariş iptal edildi. Aynı seed hatayı tekrar üretti. Süre 6 sn'ye indirilince aynı seed ve yeni seed'ler yeşil geçti. Üretimde bunun karşılığı statik üyelik (`group.instance.id`) ya da kısa bir session timeout kullanmak.
- Bütün sistem testleri ~5 dakika sürüyor ve Docker gerektiriyor. Makine yüklüyken bir container'ın başlaması zaman aşımına uğrayabiliyor.
- `docker kill` süreç çöküşünü kanıtlıyor, **makine çöküşünü değil**: işletim sisteminin sayfa önbelleği hayatta kalıyor. fsync edilmemiş veri kaybı bu testlerin kapsamı dışında.
