# 03 · Kafka Ordering

Sipariş olayları (`OrderCreated → OrderPaid → OrderShipped`) üreten bir producer ve bunları işleyen consumer'lar. Kafka'nın sıralamayı **nerede** garanti ettiğini, consumer group'ların partition'ları nasıl paylaştığını ve offset commit zamanlamasının kayıp ya da çift işlemeye nasıl yol açtığını kırarak öğrendim.

Spring Kafka yerine bilerek **düz `kafka-clients`** kullandım: `@KafkaListener` yok, poll döngüsü, commit ve kapanış elle yazıldı.

**Konular:** partition, key, sticky partitioner, consumer group, rebalance, heartbeat / `session.timeout.ms`, offset commit, at-most-once / at-least-once

## Çalıştırma

```bash
docker compose -f ../docker/kafka.yaml up -d     # tek broker, KRaft modu, localhost:9092
```

Topic'ler bilerek elle oluşturuluyor (`auto.create.topics.enable=false`):

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders-v3 --partitions 6
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic offset-lab --partitions 1
```

Sınıflar düz `main` metotları; IntelliJ'den çalıştırılıyor. Deneyler sınıfların başındaki sabitlerle (`TOPIC`, `CONSUMER_COUNT`, `MODE`) değiştiriliyor.

## Yapı

```
src/main/java/com/gorkemuysal/kafka
├── OrderProducer.java      ← 100 sipariş × 3 olay; key = orderId
├── OrderConsumer.java      ← N thread'li consumer group, sıra kontrolü, rebalance listener, düzgün kapanış
├── OffsetProducer.java     ← offset-lab'e 1000 numaralı mesaj
└── OffsetConsumer.java     ← 4 commit stratejisi, 250. mesajda çökme simülasyonu
src/main/resources
└── simplelogger.properties ← Kafka loglarını kıs, rebalance loglarını göster
```

## 1. Sıralama: partition ve key

Consumer her siparişin son olayını bir `ConcurrentHashMap`'te tutuyor ve beklenen sırada gelmeyen olayı `OUT OF ORDER` olarak logluyor.

| Topic | Producer | Consumer | Partition dağılımı | Sırası bozulan |
|---|---|---|---|---|
| 1 partition | key yok | 1 | hepsi p0 | 0 |
| 6 partition | key yok (varsayılan) | 1 | **300'ü tek partition'da** | 0 |
| 6 partition | key yok, her mesaj arası 5 ms | 1 | 231 / 69 (2 partition) | 0 |
| 6 partition | key yok, `RoundRobinPartitioner` | 1 | 50'şer | 0 |
| 6 partition | key yok, `RoundRobinPartitioner` | **3 paralel** | 50'şer | **60 / 300** ❌ |
| 6 partition | **key = orderId** | 3 paralel | 54 / 66 / 45 / 42 / 51 / 42 | **0** ✅ |

```
OUT OF ORDER: order-2 got OrderShipped after OrderCreated (consumer-0, partition=0)
OUT OF ORDER: order-2 got OrderPaid after OrderShipped (consumer-2, partition=2)
```

**Okuma:**

- **"6 partition + key yok" tek başına sırayı bozmadı.** Producer key'siz mesajları rastgele dağıtmıyor: *sticky partitioner* bir batch (varsayılan 16 KB) dolana kadar hepsini aynı partition'a yazıyor. 300 küçük mesaj tek bir batch'e sığdığı için tek partition'a gitti. Gerçek yükte mesajlar zamanla yayılır; laboratuvarda bunu `RoundRobinPartitioner` ile taklit ettim.
- **Mesajlar 6 partition'a yayılsa bile tek consumer sırayı korudu.** Sıra, farklı partition'lar **paralel** işlendiğinde bozuluyor: `OrderCreated` consumer-0'da, `OrderShipped` consumer-2'deyse hangisinin önce işleneceği yarış. Partition'ların var olma sebebi zaten paralellik.
- **Key = `orderId` düzeltti.** Partition `hash(key) % 6` ile seçiliyor; aynı siparişin bütün olayları aynı partition'a, dolayısıyla aynı consumer'a gidiyor ve yazıldıkları sırayla okunuyor. Bedeli: dağılım eşit değil (42–66).

**Neden sıra partition başına garanti, global değil?** Partition, sadece sonuna eklenen bir log; tek bir partition'daki offset sırası kesin. Ama partition'lar birbirinden bağımsız log'lar; aralarında ortak bir saat ya da sıra numarası yok. Global sıra istemek, tek partition'a (yani tek consumer'a, paralelliksiz) razı olmak demek. Çözüm, sıranın gerçekten önemli olduğu birimi (burada sipariş) key yapmak: siparişler arasında sıra yok, sipariş içinde var. Bu da bir sipariş akışı için yeterli.

## 2. Consumer group

Aynı `group.id`'ye sahip consumer'lar partition'ları paylaşıyor. `ConsumerRebalanceListener` ile kimin neyi aldığını logladım:

| Consumer sayısı | Dağılım |
|---|---|
| 1 | tek consumer 6 partition'ın hepsini aldı |
| 3 | 2'şer partition |
| 6 | 1'er partition |
| 8 | 6 consumer 1'er partition, **2 consumer `[]`, boşta** |

```
ASSIGNED 43768/consumer-6 <- []
ASSIGNED 43768/consumer-1 <- []
```

Bir partition, grup içinde **aynı anda tek bir consumer'a** verilir; aksi halde partition içindeki sıra da bozulurdu. Sonuç: **partition sayısı, paralel consumer sayısının üst sınırı.** Fazla consumer'lar boşta bekler ve biri ölürse yerini alır. Ölçeklenecek bir topic baştan yeterli partition ile açılmalı.

### Rebalance: ölüm vs. düzgün kapanış

3'er consumer'lı iki program çalıştırdım (6 consumer, 1'er partition), sonra birini durdurdum:

| Olay | Rebalance süresi | Neden |
|---|---|---|
| Program `close()` çağırmadan durdu | **~45 sn** | Kafka'ya `LeaveGroup` gitmedi; Kafka sadece heartbeat'lerin kesildiğini gördü ve `session.timeout.ms` (45000) dolana kadar bekledi |
| Yeni program gruba katıldı | **hemen** | `JoinGroup` isteği rebalance'ı anında başlatıyor |
| Shutdown hook ile düzgün kapanış | **hemen** | `wakeup()` → `WakeupException` → `close()` → `LeaveGroup` |

45 sn boyunca ölen consumer'ın 3 partition'ı **kimse tarafından okunmadı**. Kafka "gerçekten öldü mü, ağ mı koptu?" ayırt edemediği için bekliyor. `session.timeout.ms`'i düşürmek çökmelerde süreyi kısaltır ama bir GC duraklamasında canlı consumer'ı ölü saydırır. Deploy ve restart'lar çökmelerden çok daha sık olduğu için asıl kazanç düzgün kapanıştan geliyor:

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    consumers.forEach(KafkaConsumer::wakeup);   // KafkaConsumer'ın thread-safe tek metodu
    // ... sonra her thread için t.join(5000): close() bitsin
}));
```

**Gözlem:** Kalan consumer'lar partition'ları tek seferde değil **iki turda** aldı (`REVOKED`/`ASSIGNED` iki kez). Varsayılan atama listesinde `CooperativeStickyAssignor` var: partition'ları "hepsini bırak, yeniden dağıt" yerine adım adım taşıyor.

## 3. Offset commit: kayıp mı, çift işleme mi?

`offset-lab` (1 partition) topic'inde 1000 mesaj. Consumer her mesajı 20 ms "işliyor" ve bir dosyaya ("veritabanı") yazıyor. İlk çalıştırmada 250. mesajda `Runtime.halt()` ile çöküyor (`kill -9` gibi: close yok, commit yok, hook yok), ikinci çalıştırmada kaldığı yerden devam ediyor. `max.poll.records=100`.

| Strateji | Kayıp | Çift işlenen | Garanti |
|---|---|---|---|
| Auto-commit, mesaj poll döngüsünde işleniyor | **0** | 250 | at-least-once |
| Auto-commit, mesaj başka bir thread'e devrediliyor | **750** | 0 | hiçbiri |
| Manuel: **önce commit**, sonra işle | **50** | 0 | at-most-once |
| Manuel: önce işle, **sonra commit** | 0 | **50** | at-least-once |

**Okuma:**

- **Yol haritası "auto-commit = kayıp" diyordu; düz bir poll döngüsünde bu yanlış çıktı.** Auto-commit bir sonraki `poll()` içinde çalışıyor ve sadece **bir önceki poll'da dönen** mesajları commit ediyor. Döngü bir sonraki poll'a geldiyse o mesajlar işlenmiştir. 250 çift işlemenin sebebi: auto-commit 5 sn'de bir çalışıyor (`auto.commit.interval.ms`), 250 × 20 ms = 5 sn; çöküşten önce hiç commit olmamış.
- **Kayıp, "işlemeyi bitirmeden commit etmekten" geliyor.** Ya elle (`COMMIT_BEFORE`: 200–299 paketi commit edildi, yarısı işlenmeden çöktü → 50 kayıp) ya da auto-commit açıkken işi bir thread pool'a atarak (`AUTO_ASYNC`: poll döngüsü 1000 mesajı hızla kuyruğa attı, auto-commit hepsini "işlendi" saydı, kuyrukta bekleyen 750 mesaj çökmeyle gitti). Gerçek sistemlerde kayıp genelde ikinci yoldan gelir: "consumer'ı hızlandıralım" diye işi bir executor'a devretmek.
- **Commit-after kayıp üretmiyor ama çift işleme üretiyor.** Çöküşte yarım kalan paket (200–249) tekrar okunup işlendi. Çift işlenmeyi önlemek Kafka'nın değil consumer'ın işi: idempotent consumer (Faz 4).

## Yol üstünde öğrendiklerim (tuzaklar)

- **`send()` asenkron.** Mesajlar önce bellekteki bir tampona gidiyor; `flush()`/`close()` çağrılmadan program biterse gönderilmemiş mesajlar kaybolur.
- **`kafka-clients` eski `slf4j-api` (1.7) getiriyor.** `slf4j-simple` 2.x ile birleşince hiç log basılmıyor (`NOP logger`). `slf4j-api` 2.x'i açıkça eklemek gerekti.
- **`ADVERTISED_LISTENERS` sabit port istiyor.** Broker istemciye "bana `localhost:9092`'den ulaş" diyor; Docker'da port farklı eşlenirse istemci bağlanamaz.
- **Consumer group offset'i hatırlıyor.** Aynı grupla aynı topic'i tekrar okumak hiçbir şey döndürmüyor (`LAG 0`); her deneyde yeni grup adı ya da yeni topic gerekti.
- **`KafkaConsumer` thread-safe değil.** Her thread'in kendi consumer'ı olmalı; başka thread'den güvenle çağrılabilen tek metot `wakeup()`.
- **Sıra kontrolünün kendisi çöküyordu.** `EVENTS.get(indexOf(previous) + 1)`, `OrderShipped`'den sonra gelen bir olayda `IndexOutOfBounds` fırlatıp consumer thread'ini öldürüyordu. Naif sürümde sıra hiç bozulmadığı için görünmüyordu.
- **`kill -9` sonrası yeniden başlatma 45 sn hiçbir şey okumadı.** Ölen üye partition'ı `session.timeout.ms` dolana kadar tutuyor; offset deneyinde bunu 6 sn'ye indirdim.

## Kendini test et

**At-most-once, at-least-once ve exactly-once farkı ne?**

| | Mesaj kaybolabilir mi? | Mesaj iki kez işlenebilir mi? | Nasıl? |
|---|---|---|---|
| **At-most-once** | Evet | Hayır | Önce commit, sonra işle |
| **At-least-once** | Hayır | Evet | Önce işle, sonra commit |
| **Exactly-once** | Hayır | Hayır (etkisi tek) | Commit ve işlemenin etkisi atomik olmalı |

Exactly-once Kafka'da yalnızca Kafka → Kafka akışlarında (transactional producer + `read_committed`) mümkün. Consumer bir veritabanına yazıyorsa Kafka'nın commit'i ile veritabanı yazması iki ayrı sistemde iki ayrı işlem; pratikte "exactly-once" = **at-least-once + idempotent işleme** (aynı mesaj ikinci kez geldiğinde etkisi olmaz).

**Offset'i işlemeden önce mi sonra mı commit edersin, neden?**

**Sonra.** Önce commit edersem çöküşte işlenmemiş mesajlar "okundu" sayılır ve **sessizce kaybolur**: bunu fark etmek bile zor (deneyde 50 mesaj iz bırakmadan gitti). Sonra commit edersem çöküşte bazı mesajlar **tekrar** işlenir; bu görünür ve idempotent bir consumer ile zararsız hale getirilebilir. Kayıp geri alınamaz, tekrar yönetilebilir. Sipariş, ödeme gibi verilerde tercih her zaman at-least-once + idempotency.
