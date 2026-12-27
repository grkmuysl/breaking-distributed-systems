package com.gorkemuysal.food.system;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Broker çöküyor: Kafka SIGKILL ile ölür, bir süre yok, sonra aynı diskle geri gelir.
// Beklenen: Kafka yokken sipariş almaya devam ederiz (sipariş yalnızca veritabanına yazılır),
// Kafka gelince bekleyen mesajlar akar ve her sipariş yoluna devam eder. Hiçbir şey kaybolmaz, hiçbir şey iki kez olmaz.
class KafkaCrashIT {

    @BeforeAll
    static void startSystem() {
        FoodSystem.start();
    }

    @Test
    void ordersPlacedWhileKafkaIsDead_continueWhenItComesBack() throws Exception {
        String customer = "ayse-" + UUID.randomUUID();
        FoodSystem.BANK.approve(customer);
        UUID item = Orders.addMenuItem("kafka-crash-place");

        // Kafka sağken bir sipariş: menünün order'a ulaştığını da kanıtlar
        UUID before = Orders.place(customer, "kafka-crash-place", item);

        FoodSystem.crash(FoodSystem.KAFKA);

        // Kafka ölü. Sipariş yine de hemen kabul edilmeli: order yalnızca kendi veritabanına yazıyor
        long start = System.nanoTime();
        UUID during = Orders.place(customer, "kafka-crash-place", item);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));

        // Bir süre ölü kalsın: relay'ler gönderemez, consumer'lar bağlanamaz
        Thread.sleep(10_000);
        assertThat(status("order_db", "select status from orders where id = ?", during))
                .isEqualTo("PAYMENT_PENDING");

        FoodSystem.restart(FoodSystem.KAFKA, FoodSystem.KAFKA_STARTED);

        await().atMost(Duration.ofMinutes(2)).untilAsserted(() -> {
            for (UUID order : new UUID[]{before, during}) {
                assertThat(status("order_db", "select status from orders where id = ?", order))
                        .as("sipariş " + order).isEqualTo("AWAITING_RESTAURANT");
                assertThat(status("payment_db", "select status from payments where order_id = ?", order))
                        .as("ödeme " + order).isEqualTo("AUTHORIZED");
            }
        });
        for (UUID order : new UUID[]{before, during}) {
            assertThat(FoodSystem.BANK.holdCount("authorize-" + order)).as("bloke " + order).isEqualTo(1);
            assertThat(count("payment_db", "select count(*) from payments where order_id = ?", order))
                    .as("ödeme satırı " + order).isEqualTo(1);
        }
    }

    private static String status(String database, String sql, UUID id) throws Exception {
        try (Connection db = FoodSystem.database(database);
             PreparedStatement query = db.prepareStatement(sql)) {
            query.setObject(1, id);
            try (ResultSet row = query.executeQuery()) {
                return row.next() ? row.getString(1) : null;
            }
        }
    }

    private static long count(String database, String sql, UUID id) throws Exception {
        try (Connection db = FoodSystem.database(database);
             PreparedStatement query = db.prepareStatement(sql)) {
            query.setObject(1, id);
            try (ResultSet row = query.executeQuery()) {
                row.next();
                return row.getLong(1);
            }
        }
    }
}