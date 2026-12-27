# 0009 · Sistem testleri gerçek container'ları SIGKILL ile öldürür, dış denetçiyle hüküm verir

**Durum:** kabul edildi

## Bağlam

Servis başına testler her servisi tek başına, sahte komşularla doğruluyor. Asıl iddia ise sistemin bütünü hakkında: **herhangi bir servis ya da Kafka herhangi bir anda ölse de para iki kez çekilmez, hiçbir sipariş yarıda kalmaz.** Bu iddiayı yalnızca gerçek süreçleri gerçekten öldürerek test edebiliriz.

## Karar

- `system-tests` modülü beş servisi Docker imajı olarak, Postgres ve Kafka ile birlikte Testcontainers'da başlatır. Banka testin JVM'indeki bir HTTP sunucusu (`FakeBank`); container'lar ona `host.testcontainers.internal` üzerinden ulaşır.
- Çöküş `docker kill` (SIGKILL): uygulama hiçbir kapanış kodu çalıştıramaz. Aynı container `docker start` ile geri gelir, diski korunur. Bunun için şema `create-drop` yerine `update` ile oluşturulur.
- Hüküm **dış denetçide** (`ConsistencyAuditor`): her servisin veritabanını ayrı ayrı okur, D1–D7 kurallarını test tarafında eşleştirir. Veritabanları ayrı olduğu için SQL join yok. Sıralı okumalar yanlış alarm verebileceği için tek bir okuma değil, **"sistem durulduğunda ihlal kalmıyor"** iddiası test edilir: denetim ihlaller sıfırlanana kadar tekrarlanır, belli bir sürede sıfırlanmazsa kural bozulmuştur.
- `ChaosIT`: 24 sipariş (teslim, ret, cevapsız restoran, sessiz banka senaryoları) akarken 6 rastgele öldürme, Kafka en az bir kez. Bütün rastgelelik tek bir seed'den, test başlamadan üretilir ve loglanır; `-Dchaos.seed=<seed>` aynı planı tekrar çalıştırır.
- Süreler sıkıştırılır (restoran 90 sn, payment give-up 45 sn, kurye arama 1 sn, Kafka `session.timeout.ms` 6 sn) ki "sonunda" dakikalar içinde gelsin.

## Alternatifler

- **`docker stop` (SIGTERM):** uygulamaya düzgün kapanma şansı verir. Gerçek çöküşleri (OOM killer, güç kesintisi) temsil etmez.
- **Toxiproxy ile ağ hataları:** gecikme ve kopma için daha ince ayar. Ama süreç çöküşünü göstermez. İkisi birbirini tamamlar; burada çöküş seçildi.
- **Deterministik simülasyon** (FoundationDB, TigerBeetle tarzı): aynı seed aynı iş parçacığı sırasını da üretir. Bu Java/Spring/Kafka yığınında mümkün değil. Bizim seed'imiz senaryoyu tekrarlıyor, iş parçacıklarının tam sırasını değil.

## Sonuçlar

- Kaos testi ilk çalıştırmalarından birinde gerçek bir sorun buldu: Kafka'nın ölü tüketiciyi gruptan atması varsayılan `session.timeout.ms` (45 sn) kadar sürdüğü için restoran, yeniden başladıktan ~80 sn sonra partition'larını aldı. 90 sn'lik restoran süresi fiş açıldıktan 1 sn sonra doldu ve teslim edilmesi gereken sipariş iptal edildi. Aynı seed hatayı tekrar üretti. Süre 6 sn'ye indirilince aynı seed ve yeni seed'ler yeşil geçti. Üretimde bunun karşılığı statik üyelik (`group.instance.id`) ya da kısa session timeout.
- Bütün sistem testleri ~5 dakika sürüyor ve Docker gerektiriyor. Makine yüklüyken container başlangıcı zaman aşımına düşebiliyor.
- `docker kill` süreç çöküşünü kanıtlıyor, **makine çöküşünü değil**: işletim sisteminin sayfa önbelleği hayatta kalıyor. fsync edilmemiş veri kaybı bu testlerin kapsamı dışında.
