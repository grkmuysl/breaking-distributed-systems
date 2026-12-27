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

// Payment çöküp yeniden başladığında hafızası yerinde mi?
// Sahte banka tanımadığı müşterilere 503 döner: banka çağrısı "sonuç bilinmiyor" ile biter, ödeme PENDING kalır.
// PENDING ödeme, "bankaya sorduk, cevabı henüz bilmiyoruz" demek; yeniden başladıktan sonra tekrar sorabilmek
// için bu satır kalmak ZORUNDA.
class PaymentCrashIT {

    @BeforeAll
    static void startSystem() {
        FoodSystem.start();
    }

    @Test
    void pendingPaymentSurvivesPaymentCrash() throws Exception {
        UUID orderId = Orders.place("ali", "crash-place");

        await().atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> assertThat(paymentStatus(orderId)).isEqualTo("PENDING"));

        FoodSystem.crashAndRestart(FoodSystem.PAYMENT);

        assertThat(paymentStatus(orderId))
                .as("yeniden başlayan payment, çökmeden önceki PENDING ödemeyi hatırlamalı")
                .isEqualTo("PENDING");
    }

    // Satır yoksa null
    private static String paymentStatus(UUID orderId) throws Exception {
        try (Connection db = FoodSystem.database("payment_db");
             PreparedStatement query = db.prepareStatement("select status from payments where order_id = ?")) {
            query.setObject(1, orderId);
            try (ResultSet row = query.executeQuery()) {
                return row.next() ? row.getString(1) : null;
            }
        } catch (org.postgresql.util.PSQLException e) {
            return null;   // tablo henüz yok (servis açılırken)
        }
    }
}