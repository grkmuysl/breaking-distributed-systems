package com.gorkemuysal.food.payment;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;

// Kaos 3: order servisi damgalamadan önce çöktü, komut Kafka'ya İKİ KEZ düştü.
// Yeniden dengeleme (rebalance) sırasında iki kopya iki ayrı payment örneğine gidebilir ve AYNI ANDA işlenebilir.
// Beklenti: tek ödeme kaydı, bankaya tek bloke isteği.
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class DuplicateRaceTest {

    @Autowired PaymentService paymentService;
    @Autowired PaymentRepository payments;
    @Autowired FakeBank bank;

    @Test
    void sameCommandProcessedConcurrently_onePayment_oneBankHold() throws Exception {
        for (int i = 0; i < 20; i++) {
            UUID orderId = UUID.randomUUID();
            AuthorizePayment command = new AuthorizePayment(orderId, "race-customer", 25050);
            String messageKey = "AuthorizePayment:" + orderId;

            // İki "örnek" aynı anda başlasın
            CountDownLatch start = new CountDownLatch(1);
            List<CompletableFuture<Void>> copies = new ArrayList<>();
            for (int copy = 0; copy < 2; copy++) {
                copies.add(CompletableFuture.runAsync(() -> {
                    await(start);
                    try {
                        paymentService.authorize(messageKey, command);
                    } catch (RuntimeException ignored) {
                        // Yarışı kaybeden kopya hata alabilir; gerçekte Kafka onu yeniden teslim eder
                        // ve ikinci denemede "daha önce işlendi" diye atlanır.
                    }
                }));
            }
            start.countDown();
            CompletableFuture.allOf(copies.toArray(CompletableFuture[]::new)).join();

            assertThat(payments.findByOrderId(orderId)).hasSize(1);
            assertThat(bank.receivedKeys().stream().filter(("authorize-" + orderId)::equals)).hasSize(1);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}