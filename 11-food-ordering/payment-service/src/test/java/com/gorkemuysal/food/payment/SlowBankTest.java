package com.gorkemuysal.food.payment;

import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = {"bank.timeout=1s", "payment.retry.backoff=1m"})
class SlowBankTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired PaymentRepository payments;
    @Autowired OutboxEventRepository outbox;
    @Autowired FakeBank bank;

    @Test
    void bankTooSlow_paymentStaysPending_withoutBlockingForLong() {
        UUID orderId = UUID.randomUUID();
        String payload = """
                {"orderId":"%s","customerId":"slow-bank","amountKurus":25050}""".formatted(orderId);
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.commands", orderId.toString(), payload);
        record.headers().add("type", "AuthorizePayment".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();

        // Banka 5 sn'de cevap veriyor ama biz 1 sn'den fazla beklemiyoruz.
        // Ödeme kaydı hemen PENDING olarak görünmeli; bankayı beklerken hiçbir şey kilitli kalmamalı.
        await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                assertThat(payments.findByOrderId(orderId))
                        .singleElement()
                        .extracting(Payment::getStatus)
                        .isEqualTo(PaymentStatus.PENDING));

        // Sonuç bilinmiyor: order'a ne "onaylandı" ne "reddedildi" denmeli
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(payments.findByOrderId(orderId).getFirst().getStatus()).isEqualTo(PaymentStatus.PENDING);
            assertThat(outbox.findByAggregateId(orderId)).isEmpty();
        });
        // Banka isteği aldı ve parayı bloke etti; biz bunu henüz bilmiyoruz
        assertThat(bank.receivedKeys()).contains("authorize-" + orderId);
    }
}