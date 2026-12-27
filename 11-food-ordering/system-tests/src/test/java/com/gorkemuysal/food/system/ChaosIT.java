package com.gorkemuysal.food.system;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Rastgele kaos: siparişler akarken servisler ve Kafka rastgele anlarda SIGKILL ile ölür ve geri gelir.
// Kaos bittikten sonra sistem durulmalı: her sipariş beklenen son durumuna ulaşmalı, hiçbir kural bozulmamalı,
// para hiçbir sipariş için iki kez bloke edilmemeli.
//
// Yeniden üretilebilirlik: bütün rastgele kararlar tek bir seed'den, test başlamadan ÖNCE tek seferde üretilir.
// Seed loga yazılır; kırmızı bir çalıştırmayı aynı planla tekrarlamak için: -Dchaos.seed=<seed>
class ChaosIT {

    private static final int ORDERS = 24;
    private static final int KILLS = 6;
    private static final String RESTAURANT = "chaos-place";

    // Her sipariş için senaryo: test, restoranın ve kuryenin yerine bu senaryoya göre davranır
    enum Scenario {
        DELIVERED,      // restoran kabul eder, kurye teslim eder
        REJECTED,       // restoran reddeder
        IGNORED,        // restoran hiç cevap vermez: zaman aşımı iptal eder
        BANK_SILENT     // banka hiç cevap vermez: payment vazgeçer, sipariş iptal olur
    }

    record Kill(Duration after, GenericContainer<?> target, String name) {}

    @BeforeAll
    static void startSystem() {
        FoodSystem.start();
    }

    @Test
    void randomCrashes_systemSettlesWithNoBrokenRule() throws Exception {
        long seed = Long.getLong("chaos.seed", new Random().nextLong());
        log("seed=" + seed + " (tekrar için: -Dchaos.seed=" + seed + ")");

        // 1) Plan: bütün rastgelelik burada, çalıştırmadan önce
        Random random = new Random(seed);
        List<Scenario> scenarios = new ArrayList<>();
        for (int i = 0; i < ORDERS; i++) {
            int roll = random.nextInt(100);
            scenarios.add(roll < 50 ? Scenario.DELIVERED
                    : roll < 70 ? Scenario.REJECTED
                    : roll < 85 ? Scenario.IGNORED
                    : Scenario.BANK_SILENT);
        }
        List<GenericContainer<?>> targets = new ArrayList<>(FoodSystem.SERVICES);
        targets.add(FoodSystem.KAFKA);
        List<Duration> gaps = new ArrayList<>();   // siparişler arası bekleme: iş yükü kaosla iç içe geçsin
        for (int i = 0; i < ORDERS; i++) {
            gaps.add(Duration.ofMillis(300 + random.nextInt(1700)));
        }
        int kafkaTurn = random.nextInt(KILLS);   // broker en az bir kez ölsün
        List<Kill> kills = new ArrayList<>();
        for (int i = 0; i < KILLS; i++) {
            GenericContainer<?> target = i == kafkaTurn ? FoodSystem.KAFKA : targets.get(random.nextInt(targets.size()));
            String name = target == FoodSystem.KAFKA ? "kafka" : target.getNetworkAliases().getLast();
            kills.add(new Kill(Duration.ofMillis(1000 + random.nextInt(5000)), target, name));
        }
        log("senaryolar=" + scenarios);
        log("öldürmeler=" + kills.stream().map(k -> k.after().toMillis() + "ms bekle, " + k.name()).toList());

        // 2) Hazırlık (kaos başlamadan): kuryeler, menü, müşteriler
        seedCouriers(5);
        String payingCustomer = "kaos-" + seed;
        String silentBankCustomer = "kaos-sessiz-banka-" + seed;
        FoodSystem.BANK.approve(payingCustomer);   // diğerini banka tanımaz: 503, sonuç hep bilinmiyor
        UUID item = Orders.addMenuItem(RESTAURANT);

        // 3) Kaos, ayrı bir iş parçacığında plana göre
        AtomicBoolean chaosDone = new AtomicBoolean();
        CompletableFuture<Void> chaos = CompletableFuture.runAsync(() -> {
            for (Kill kill : kills) {
                sleep(kill.after());
                log("KILL " + kill.name());
                FoodSystem.crash(kill.target());
                FoodSystem.restart(kill.target(),
                        kill.target() == FoodSystem.KAFKA ? FoodSystem.KAFKA_STARTED : FoodSystem.SERVICE_STARTED);
                log("RESTARTED " + kill.name());
            }
            chaosDone.set(true);
        });

        // 4) İş yükü: siparişleri ver, restoran ve kurye gibi davran. Kaos sürerken her çağrı başarısız olabilir.
        Map<UUID, Scenario> orders = new ConcurrentHashMap<>();
        for (int i = 0; i < ORDERS; i++) {
            Scenario scenario = scenarios.get(i);
            sleep(gaps.get(i));
            String customer = scenario == Scenario.BANK_SILENT ? silentBankCustomer : payingCustomer;
            orders.put(Orders.place(customer, RESTAURANT, item), scenario);
            actAsRestaurantAndCourier(orders);
        }
        log(orders.size() + " sipariş verildi");

        // 5) Hüküm: kaos bitsin, sistem durulsun. Bu sürede herkes son durumuna ulaşmalı ve ihlal kalmamalı.
        await().atMost(Duration.ofMinutes(5)).pollInterval(Duration.ofSeconds(2)).untilAsserted(() -> {
            actAsRestaurantAndCourier(orders);
            assertThat(chaosDone).as("kaos planı bitti").isTrue();
            Map<UUID, String> status = orderStatuses();
            for (var order : orders.entrySet()) {
                String expected = order.getValue() == Scenario.DELIVERED ? "DELIVERED" : "CANCELLED";
                assertThat(status.get(order.getKey()))
                        .as("sipariş %s (%s)", order.getKey(), order.getValue()).isEqualTo(expected);
            }
            assertThat(ConsistencyAuditor.audit(orders.keySet()))
                    .allSatisfy((rule, broken) -> assertThat(broken).as(rule).isEmpty());
        });
        chaos.join();

        for (UUID order : orders.keySet()) {
            assertThat(FoodSystem.BANK.holdCount("authorize-" + order)).as("bloke " + order).isLessThanOrEqualTo(1);
        }
        log("tamam: " + orders.size() + " sipariş, " + KILLS + " çöküş, ihlal yok");
    }

    // Restoranın tableti ve kuryenin telefonu: siparişin o anki durumuna ve senaryosuna göre bir sonraki hamle.
    // Her çağrı başarısız olabilir (servis ölü, mesaj henüz gelmedi); bir sonraki turda tekrar denenir.
    // Aynı kararı iki kez göndermek zararsız: uç noktalar idempotent (ALREADY_DECIDED, ALREADY_COMPLETED).
    private static void actAsRestaurantAndCourier(Map<UUID, Scenario> orders) {
        Map<UUID, String> status;
        Map<UUID, UUID> courierOf;
        try {
            status = orderStatuses();
            courierOf = busyCouriers();
        } catch (Exception e) {
            return;
        }
        for (var order : orders.entrySet()) {
            UUID id = order.getKey();
            try {
                switch (order.getValue()) {
                    case DELIVERED -> {
                        if ("AWAITING_RESTAURANT".equals(status.get(id))) {
                            Orders.send("POST", FoodSystem.url(FoodSystem.RESTAURANT) + "/tickets/" + id + "/accept", "");
                        } else if ("COURIER_ASSIGNED".equals(status.get(id)) && courierOf.containsKey(id)) {
                            Orders.send("POST", FoodSystem.url(FoodSystem.COURIER)
                                    + "/couriers/" + courierOf.get(id) + "/deliveries/" + id + "/delivered", "");
                        }
                    }
                    case REJECTED -> {
                        if ("AWAITING_RESTAURANT".equals(status.get(id))) {
                            Orders.send("POST", FoodSystem.url(FoodSystem.RESTAURANT) + "/tickets/" + id + "/reject", "");
                        }
                    }
                    case IGNORED, BANK_SILENT -> {
                    }
                }
            } catch (Exception e) {
                // servis o an ölü: sonraki turda
            }
        }
    }

    private static Map<UUID, String> orderStatuses() throws Exception {
        Map<UUID, String> result = new HashMap<>();
        try (Connection db = FoodSystem.database("order_db");
             Statement query = db.createStatement();
             ResultSet rows = query.executeQuery("select id, status from orders")) {
            while (rows.next()) {
                result.put(rows.getObject(1, UUID.class), rows.getString(2));
            }
        }
        return result;
    }

    // sipariş → onu taşıyan kurye
    private static Map<UUID, UUID> busyCouriers() throws Exception {
        Map<UUID, UUID> result = new HashMap<>();
        try (Connection db = FoodSystem.database("courier_db");
             Statement query = db.createStatement();
             ResultSet rows = query.executeQuery(
                     "select current_order_id, id from couriers where status = 'BUSY'")) {
            while (rows.next()) {
                result.put(rows.getObject(1, UUID.class), rows.getObject(2, UUID.class));
            }
        }
        return result;
    }

    // Kurye kaydı için bir uç nokta yok (kuryeler başka bir sistemden gelir); doğrudan veritabanına
    private static void seedCouriers(int count) throws Exception {
        try (Connection db = FoodSystem.database("courier_db");
             PreparedStatement insert = db.prepareStatement("""
                     insert into couriers (id, name, status, available_since)
                     values (gen_random_uuid(), ?, 'AVAILABLE', now())""")) {
            for (int i = 1; i <= count; i++) {
                insert.setString(1, "kaos-kurye-" + i);
                insert.executeUpdate();
            }
        }
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final long START = System.nanoTime();

    private static void log(String message) {
        System.out.printf("CHAOS +%.1fs %s%n", (System.nanoTime() - START) / 1e9, message);
    }
}