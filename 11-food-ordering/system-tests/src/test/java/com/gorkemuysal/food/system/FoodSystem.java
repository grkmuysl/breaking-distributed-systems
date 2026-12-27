package com.gorkemuysal.food.system;

import com.github.dockerjava.api.model.ExposedPort;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

// Bütün sistem, gerçek konteynerler olarak: bir Postgres (servis başına ayrı veritabanı), bir Kafka,
// beş servis. Konteynerler aynı Docker ağında birbirini adıyla bulur (ör. "kafka", "postgres").
// Test sürecinde bir kez başlatılır; bütün sistem testleri aynı ortamı paylaşır.
final class FoodSystem {

    static final Network NETWORK = Network.newNetwork();

    // Açılış satırları: yeniden başlatmada "artık hazır" işareti olarak beklenir
    static final String SERVICE_STARTED = ".*Started .*Application in.*";
    static final String KAFKA_STARTED = ".*Kafka Server started.*";

    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse("postgres:17"))
            .withNetwork(NETWORK)
            .withNetworkAliases("postgres")
            // Postgres ilk açılışta bu klasördeki betikleri çalıştırır: her servise kendi veritabanı
            .withCopyToContainer(Transferable.of("""
                    create database order_db;
                    create database payment_db;
                    create database restaurant_db;
                    create database courier_db;
                    create database notification_db;
                    """), "/docker-entrypoint-initdb.d/00-databases.sql");

    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:4.3.0"))
            .withNetwork(NETWORK)
            .withNetworkAliases("kafka")
            // Konteynerlerin Kafka'ya ağ içinden ulaşacağı adres (test sürecininki ayrı, dışarıdan)
            .withListener("kafka:19092");

    // Konteynerlerden ÖNCE başlamalı: konteynerler açılırken test sürecindeki porta yol açılır
    static final FakeBank BANK = FakeBank.start();

    static final GenericContainer<?> ORDER = service("order-service", 8081, "order_db", Map.of());
    static final GenericContainer<?> PAYMENT = service("payment-service", 8082, "payment_db",
            Map.of("BANK_URL", BANK.url()));
    static final GenericContainer<?> RESTAURANT = service("restaurant-service", 8083, "restaurant_db", Map.of());
    static final GenericContainer<?> COURIER = service("courier-service", 8084, "courier_db", Map.of());
    static final GenericContainer<?> NOTIFICATION = service("notification-service", 8085, "notification_db", Map.of());

    static final List<GenericContainer<?>> SERVICES = List.of(ORDER, PAYMENT, RESTAURANT, COURIER, NOTIFICATION);

    private static boolean started;

    private FoodSystem() {
    }

    static synchronized void start() {
        if (started) {
            return;
        }
        Startables.deepStart(POSTGRES, KAFKA).join();
        Startables.deepStart(SERVICES.stream()).join();   // beş servis paralel açılır
        started = true;
    }

    // Gerçek çöküş: SIGKILL. Spring'e "kapanıyorum" haberi gitmez; süreç hangi satırdaysa orada ölür.
    // Sonra AYNI konteyneri yeniden başlatır (yeni bir süreç, aynı ayarlar) ve uygulama açılana kadar bekler.
    static void crashAndRestart(GenericContainer<?> service) {
        crash(service);
        restart(service, SERVICE_STARTED);
    }

    static void crash(GenericContainer<?> container) {
        DockerClientFactory.instance().client().killContainerCmd(container.getContainerId()).exec();
    }

    // Öldürülmüş konteyneri yeniden başlatır; logda "açıldım" satırı bir kez daha görünene kadar bekler.
    // Konteyner silinmediği için diski (Postgres'in, Kafka'nın dosyaları) yerinde durur.
    static void restart(GenericContainer<?> container, String startedLine) {
        long startsBefore = count(container, startedLine);
        DockerClientFactory.instance().client().startContainerCmd(container.getContainerId()).exec();
        await().atMost(Duration.ofMinutes(2)).until(() -> count(container, startedLine) > startsBefore);
    }

    // Konteyner logunda bu satır kaç kez geçiyor: her açılış bir tane
    private static long count(GenericContainer<?> container, String line) {
        return container.getLogs().lines().filter(l -> l.matches(line)).count();
    }

    // Test sürecinden bir servisin veritabanına doğrudan bağlantı (dışarıdan, eşlenmiş port üzerinden)
    static Connection database(String name) throws SQLException {
        String url = "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/" + name;
        return DriverManager.getConnection(url, POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    // Servisin dışarıdan adresi. Her seferinde Docker'a sorulur: yeniden başlatılan konteyner
    // dışarıya farklı bir portla açılabilir, açılışta öğrenilen port artık geçersiz olabilir.
    static String url(GenericContainer<?> service) {
        var ports = DockerClientFactory.instance().client().inspectContainerCmd(service.getContainerId()).exec()
                .getNetworkSettings().getPorts().getBindings();
        var bindings = ports.get(new ExposedPort(service.getExposedPorts().getFirst()));
        if (bindings == null || bindings.length == 0) {
            throw new IllegalStateException(service.getDockerImageName() + " şu an çalışmıyor");
        }
        return "http://" + service.getHost() + ":" + bindings[0].getHostPortSpec();
    }

    private static GenericContainer<?> service(String name, int port, String database, Map<String, String> extraEnv) {
        GenericContainer<?> container = new GenericContainer<>(image(name))
                .withNetwork(NETWORK)
                .withNetworkAliases(name)
                .withEnv("SPRING_DATASOURCE_URL", "jdbc:postgresql://postgres:5432/" + database)
                .withEnv("SPRING_DATASOURCE_USERNAME", POSTGRES.getUsername())
                .withEnv("SPRING_DATASOURCE_PASSWORD", POSTGRES.getPassword())
                .withEnv("SPRING_KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
                // Servislerin varsayılanı create-drop: açılışta tabloları silip baştan kurar. Birim testleri için
                // doğru (her test temiz başlar), ama burada yeniden başlayan servis bütün hafızasını kaybeder.
                // update: tablo yoksa kurar, varsa dokunmaz.
                .withEnv("SPRING_JPA_HIBERNATE_DDL_AUTO", "update")
                // Sıkıştırılmış zaman: kodun mantığı aynı, yalnızca saat hızlı. Varsayılanlar (5 dk, 2 dk, 5 sn, 10 sn)
                // gerçek dünya için; testte bir siparişin "sonunda" birkaç dakikaya değil, birkaç saniyeye sığsın.
                .withEnv("ORDER_RESTAURANT_TIMEOUT", "90s")
                .withEnv("PAYMENT_PENDING_GIVEUPAFTER", "45s")
                .withEnv("PAYMENT_RETRY_BACKOFF", "1s")
                .withEnv("COURIER_SEARCH_INTERVALMS", "1000")
                // Saati sıkıştırınca altyapının saatini de sıkıştır: Kafka ölen bir consumer'ı ancak session.timeout.ms
                // (varsayılan 45 sn) sonra gruptan atar ve o zamana kadar partition'ları kimse okumaz. 90 sn'lik restoran
                // süresinin yanında 45 sn'lik duraklama iş kuralını bozar (gerçekte 5 dk yanında 45 sn sorun değil).
                // Bu ayarın adında nokta olduğu için ortam değişkeniyle değil, JSON ile veriliyor.
                .withEnv("SPRING_APPLICATION_JSON", """
                        {"spring.kafka.consumer.properties.session.timeout.ms": "6000",
                         "spring.kafka.consumer.properties.heartbeat.interval.ms": "2000"}""")
                .withExposedPorts(port)
                .waitingFor(Wait.forLogMessage(SERVICE_STARTED + "\\n", 1)
                        .withStartupTimeout(Duration.ofMinutes(2)))
                .dependsOn(POSTGRES, KAFKA);
        extraEnv.forEach(container::withEnv);
        return container;
    }

    // Servis imajı, kök dizindeki Dockerfile ile test başında üretilir.
    // Docker'a yalnızca Dockerfile ve o servisin jar'ı gönderilir; bütün proje klasörü değil.
    private static ImageFromDockerfile image(String service) {
        Path root = projectRoot();
        String jar = service + "/target/" + service + "-0.0.1-SNAPSHOT.jar";
        if (!Files.exists(root.resolve(jar))) {
            throw new IllegalStateException(jar + " yok: önce ./mvnw package (ya da ./mvnw verify) çalıştır");
        }
        return new ImageFromDockerfile("food/" + service, false)
                .withFileFromPath("Dockerfile", root.resolve("Dockerfile"))
                .withFileFromPath(jar, root.resolve(jar))
                .withBuildArg("SERVICE", service);
    }

    // Testler system-tests klasöründen çalışır; proje kökü bir üst klasör
    private static Path projectRoot() {
        return Stream.of(Path.of("..").toAbsolutePath().normalize(), Path.of("").toAbsolutePath())
                .filter(p -> Files.exists(p.resolve("Dockerfile")))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Dockerfile bulunamadı"));
    }
}