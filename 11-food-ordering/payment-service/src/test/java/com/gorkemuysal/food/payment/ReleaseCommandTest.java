package com.gorkemuysal.food.payment;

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
@SpringBootTest(properties = {"payment.retry.backoff=1s", "payment.retry.delay-ms=200"})
class ReleaseCommandTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired PaymentRepository payments;
    @Autowired FakeBank bank;

    @Test
    void releaseAfterAuthorize_bankRemovesTheHold() {
        UUID orderId = UUID.randomUUID();

        send(orderId, "AuthorizePayment", """
                {"orderId":"%s","customerId":"bob","amountKurus":18000}""".formatted(orderId));
        send(orderId, "ReleasePayment", """
                {"orderId":"%s"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(payments.findByOrderId(orderId))
                        .singleElement()
                        .extracting(Payment::getStatus)
                        .isEqualTo(PaymentStatus.RELEASED));
        // Sadece bizim tablomuz değil, bankadaki bloke de kalkmış olmalı
        assertThat(bank.releasedAuthorizations()).contains("authorize-" + orderId);
    }

    @Test
    void bankFailsFirstRelease_releaseIsRetriedUntilConfirmed() {
        UUID orderId = UUID.randomUUID();

        send(orderId, "AuthorizePayment", """
                {"orderId":"%s","customerId":"shaky-bank","amountKurus":18000}""".formatted(orderId));
        send(orderId, "ReleasePayment", """
                {"orderId":"%s"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(payments.findByOrderId(orderId)).singleElement()
                        .extracting(Payment::getStatus).isEqualTo(PaymentStatus.RELEASED));
        assertThat(bank.releasedAuthorizations()).contains("authorize-" + orderId);
        // İlk deneme 503 aldı, ikincisi kabul edildi: aynı anahtarla en az iki kez gönderildi
        assertThat(bank.receivedKeys())
                .filteredOn(key -> key.equals("release-authorize-" + orderId))
                .hasSizeGreaterThanOrEqualTo(2);
    }

    private void send(UUID orderId, String type, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.commands", orderId.toString(), payload);
        record.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}