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

// En tehlikeli an: banka parayı bloke etti, cevabı yola çıktı, payment cevabı yazamadan öldü.
// Banka "bloke var" diyor, payment'ın veritabanı "bilmiyorum (PENDING)" diyor.
// Beklenen: payment yeniden başlayınca bankaya AYNI anahtarla tekrar sorar, banka yeni bloke açmaz,
// ödeme AUTHORIZED olur ve order bunu öğrenir. Sonuç: tek bloke.
class BankCrashIT {

    @BeforeAll
    static void startSystem() {
        FoodSystem.start();
    }

    @Test
    void paymentKilledWhileBankReplies_endsWithExactlyOneHold() throws Exception {
        String customer = "veli-" + UUID.randomUUID();
        FoodSystem.BANK.approveButFreezeFirstReply(customer);

        UUID orderId = Orders.place(customer, "bank-crash-place");
        String key = "authorize-" + orderId;

        // Banka blokeyi açtı ve cevabı tutuyor: tam bu anda payment'ı öldür
        await().atMost(Duration.ofSeconds(60)).until(() -> FoodSystem.BANK.hasHold(key));
        FoodSystem.crashAndRestart(FoodSystem.PAYMENT);

        await().atMost(Duration.ofSeconds(90)).untilAsserted(() -> {
            assertThat(status("payment_db", "select status from payments where order_id = ?", orderId))
                    .isEqualTo("AUTHORIZED");
            assertThat(status("order_db", "select status from orders where id = ?", orderId))
                    .isEqualTo("AWAITING_RESTAURANT");
        });
        assertThat(FoodSystem.BANK.holdCount(key))
                .as("para tek kez bloke edilmeli")
                .isEqualTo(1);
        assertThat(FoodSystem.BANK.calls(key))
                .as("payment yeniden başladıktan sonra bankaya aynı anahtarla tekrar sormuş olmalı")
                .isGreaterThanOrEqualTo(2);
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
}