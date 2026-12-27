# 03 · Kafka Ordering

Her sipariş için sırasıyla `OrderCreated`, `OrderPaid` ve `OrderShipped` olaylarını üreten bir producer ve bunları işleyen consumer'lar. Kafka'nın sıralamayı **nerede** garanti ettiğini, consumer group'ların partition'ları nasıl paylaştığını ve offset commit zamanlamasının kayıp ya da çift işlemeye nasıl yol açtığını kırarak öğrendim.

Spring Kafka yerine bilerek **düz `kafka-clients`** kullandım. `@KafkaListener` gibi bir kolaylık yok; poll döngüsünü, offset commit'ini ve consumer'ın kapanışını elle yazdım ki her birinin ne yaptığını görebileyim.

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
- **`orderId`'yi key yapmak sorunu çözdü.** Partition `hash(key) % 6` ile seçiliyor, yani aynı siparişin bütün olayları aynı partition'a, dolayısıyla aynı consumer'a gidiyor ve yazıldıkları sırayla okunuyor. Bedeli, partition'lar arasındaki dağılımın eşit olmaması (42 ile 66 arası).

**Neden sıra partition başına garanti, global değil?** Partition, yalnızca sonuna ekleme yapılan bir log; tek bir partition içindeki offset sırası kesin. Ama partition'lar birbirinden bağımsız log'lar ve aralarında ortak bir saat ya da sıra numarası yok. Bütün topic için tek bir sıra istemek, tek partition'a, yani paralelliği olmayan tek bir consumer'a razı olmak demek. Çözüm, sıranın gerçekten önemli olduğu birimi (burada siparişi) key yapmak. Böylece farklı siparişlerin olayları arasında sıra garantisi olmuyor, ama aynı siparişin olayları her zaman sırayla işleniyor. Bir sipariş akışı için bu yeterli.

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

Bir partition, grup içinde **aynı anda yalnızca bir consumer'a** verilir; aksi halde partition içindeki sıra da bozulurdu. Bu yüzden **partition sayısı, paralel çalışabilecek consumer sayısının üst sınırı.** Fazladan eklenen consumer'lar boşta bekler ve çalışan biri ölürse onun yerini alır. Ölçeklenecek bir topic baştan yeterli partition ile açılmalı.

### Rebalance: ölüm vs. düzgün kapanış

3'er consumer'lı iki program çalıştırdım (6 consumer, 1'er partition), sonra birini durdurdum:

| Olay | Rebalance süresi | Neden |
|---|---|---|
| Program `close()` çağırmadan durdu | **~45 sn** | Kafka'ya `LeaveGroup` gitmedi; Kafka sadece heartbeat'lerin kesildiğini gördü ve `session.timeout.ms` (45000) dolana kadar bekledi |
| Yeni program gruba katıldı | **hemen** | `JoinGroup` isteği rebalance'ı anında başlatıyor |
| Shutdown hook ile düzgün kapanış | **hemen** | `wakeup()` poll döngüsünü `WakeupException` ile kırıyor, ardından `close()` Kafka'ya `LeaveGroup` gönderiyor |

45 saniye boyunca ölen consumer'ın 3 partition'ı **hiç kimse tarafından okunmadı**. Kafka, consumer'ın gerçekten mi öldüğünü yoksa yalnızca ağın mı koptuğunu ayırt edemediği için bekliyor. `session.timeout.ms`'i düşürmek çöküşlerde bu süreyi kısaltır, ama uzun bir GC duraklamasında canlı bir consumer'ı ölü saydırabilir. Deploy ve restart'lar çöküşlerden çok daha sık olduğu için asıl kazanç, consumer'ı düzgün kapatmaktan geliyor:

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    consumers.forEach(KafkaConsumer::wakeup);   // KafkaConsumer'ın thread-safe tek metodu
    // ... sonra her thread için t.join(5000): close() bitsin
}));
```

**Gözlem:** Kalan consumer'lar partition'ları tek seferde değil **iki turda** aldı; loglarda `REVOKED`/`ASSIGNED` iki kez göründü. Sebebi, varsayılan atama stratejileri arasındaki `CooperativeStickyAssignor`: bütün partition'ları bırakıp baştan dağıtmak yerine yalnızca taşınması gerekenleri adım adım taşıyor.

## 3. Offset commit: kayıp mı, çift işleme mi?

Tek partition'lı `offset-lab` topic'inde 1000 mesaj var. Consumer her mesajı 20 ms boyunca "işliyor" ve sonucu veritabanı yerine geçen bir dosyaya yazıyor. İlk çalıştırmada 250. mesajda `Runtime.halt()` ile çöküyor; bu `kill -9` gibi davranıyor, yani ne `close()` ne commit ne de shutdown hook çalışıyor. İkinci çalıştırmada consumer son commit edilen offset'ten devam ediyor. Her `poll()` en fazla 100 mesaj döndürüyor (`max.poll.records=100`).

| Strateji | Kayıp | Çift işlenen | Garanti |
|---|---|---|---|
| Auto-commit, mesaj poll döngüsünde işleniyor | **0** | 250 | at-least-once |
| Auto-commit, mesaj başka bir thread'e devrediliyor | **750** | 0 | hiçbiri |
| Manuel: **önce commit**, sonra işle | **50** | 0 | at-most-once |
| Manuel: önce işle, **sonra commit** | 0 | **50** | at-least-once |

**Okuma:**

- **Yol haritası "auto-commit mesaj kaybettirir" diyordu; düz bir poll döngüsünde bu doğru çıkmadı.** Auto-commit bir sonraki `poll()` çağrısının içinde çalışıyor ve yalnızca **bir önceki poll'un döndürdüğü** mesajları commit ediyor. Döngü bir sonraki poll'a geldiyse o mesajlar zaten işlenmiş demektir. 250 mesajın iki kez işlenmesinin sebebi şu: auto-commit 5 saniyede bir çalışıyor (`auto.commit.interval.ms`) ve 250 mesaj × 20 ms de tam 5 saniye ediyor, yani çöküşten önce hiç commit yapılamamıştı.
- **Kayıp, mesajı işlemeyi bitirmeden offset'i commit etmekten geliyor.** Bu iki yoldan olabiliyor. Birincisi elle önce commit etmek (`COMMIT_BEFORE`): 200–299 arası paket commit edildi, consumer paketin yarısını işlemeden çöktü ve 50 mesaj kayboldu. İkincisi auto-commit açıkken işi bir thread pool'a devretmek (`AUTO_ASYNC`): poll döngüsü 1000 mesajı hızla kuyruğa attı, auto-commit hepsini "işlendi" saydı ve kuyrukta bekleyen 750 mesaj çöküşle birlikte kayboldu. Gerçek sistemlerde kayıp genellikle bu ikinci yoldan gelir: "consumer'ı hızlandıralım" diye işi bir executor'a devretmekten.
- **Önce işleyip sonra commit etmek kayıp üretmiyor, ama çift işleme üretiyor.** Çöküşte yarım kalan paketin işlenmiş kısmı (200–249) yeniden okunup tekrar işlendi. Bu tekrarı önlemek Kafka'nın değil consumer'ın işi: aynı mesaj ikinci kez geldiğinde etkisi olmayan bir idempotent consumer gerekiyor (06 · Loyalty Points'te ele aldım).

## Yol üstünde öğrendiklerim (tuzaklar)

- **`send()` asenkron çalışır.** Mesajlar önce bellekteki bir tampona yazılıyor; program `flush()` ya da `close()` çağırmadan biterse tamponda bekleyen mesajlar hiç gönderilmeden kaybolur.
- **`kafka-clients` eski `slf4j-api` (1.7) getiriyor.** `slf4j-simple` 2.x ile birleşince hiç log basılmıyor (`NOP logger`). `slf4j-api` 2.x'i açıkça eklemek gerekti.
- **`ADVERTISED_LISTENERS` sabit port istiyor.** Broker istemciye "bana `localhost:9092`'den ulaş" diyor; Docker'da port farklı eşlenirse istemci bağlanamaz.
- **Consumer group kaldığı offset'i hatırlıyor.** Aynı grupla aynı topic'i tekrar okumak hiçbir mesaj döndürmedi (`LAG 0`), bu yüzden her deneyde yeni bir grup adı ya da yeni bir topic kullanmam gerekti.
- **`KafkaConsumer` thread-safe değil.** Her thread'in kendi consumer'ı olmalı; başka thread'den güvenle çağrılabilen tek metot `wakeup()`.
- **Sıra kontrolünün kendisi çöküyordu.** `EVENTS.get(indexOf(previous) + 1)`, `OrderShipped`'den sonra gelen bir olayda `IndexOutOfBounds` fırlatıp consumer thread'ini öldürüyordu. Naif sürümde sıra hiç bozulmadığı için görünmüyordu.
- **`kill -9` sonrası yeniden başlatılan consumer 45 saniye hiçbir şey okumadı.** Kafka, ölen üyenin partition'ını `session.timeout.ms` dolana kadar ona ayrılmış tutuyor. Offset deneyinde beklememek için bu süreyi 6 saniyeye indirdim.

## Kendini test et

**At-most-once, at-least-once ve exactly-once farkı ne?**

| | Mesaj kaybolabilir mi? | Mesaj iki kez işlenebilir mi? | Nasıl? |
|---|---|---|---|
| **At-most-once** | Evet | Hayır | Önce commit, sonra işle |
| **At-least-once** | Hayır | Evet | Önce işle, sonra commit |
| **Exactly-once** | Hayır | Hayır (etkisi tek) | Commit ve işlemenin etkisi atomik olmalı |

Kafka'da exactly-once yalnızca Kafka'dan okuyup yine Kafka'ya yazan akışlarda mümkün (transactional producer ve `read_committed` ile). Consumer bir veritabanına yazıyorsa, Kafka'daki offset commit'i ile veritabanı yazısı iki ayrı sistemde iki ayrı işlem olarak kalıyor. Bu yüzden pratikte "exactly-once", **at-least-once teslimat ile idempotent işlemenin** birleşimi demek: mesaj birden fazla gelebilir, ama ikinci gelişinin hiçbir etkisi olmaz.

**Offset'i işlemeden önce mi sonra mı commit edersin, neden?**

**Sonra.** Önce commit edersem, çöküşte henüz işlenmemiş mesajlar "okundu" sayılır ve **sessizce kaybolur**; bunu fark etmek bile zordur (deneyde 50 mesaj iz bırakmadan gitti). Sonra commit edersem, çöküşte bazı mesajlar **tekrar** işlenir. Bu görünür bir sorundur ve idempotent bir consumer ile zararsız hale getirilebilir. Kayıp geri alınamaz, tekrar ise yönetilebilir. Bu yüzden sipariş, ödeme gibi verilerde tercih her zaman at-least-once teslimat ile idempotent işlemedir.
