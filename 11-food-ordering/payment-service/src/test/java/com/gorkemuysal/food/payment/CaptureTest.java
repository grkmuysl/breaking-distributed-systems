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
@SpringBootTest(properties = {"bank.timeout=1s", "payment.retry.backoff=1s", "payment.retry.delay-ms=200"})
class CaptureTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired PaymentRepository payments;
    @Autowired FakeBank bank;

    @Test
    void captureAfterAuthorize_chargesTheCustomerOnce() {
        UUID orderId = authorizeAndCapture("erin");

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(payments.findByOrderId(orderId)).singleElement()
                        .extracting(Payment::getStatus).isEqualTo(PaymentStatus.CAPTURED));
        assertThat(bank.chargesFor("authorize-" + orderId)).isEqualTo(1);
    }

    @Test
    void captureAnswerLost_retriedWithSameKey_customerStillChargedOnce() {
        UUID orderId = authorizeAndCapture("slow-capture");

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(payments.findByOrderId(orderId)).singleElement()
                        .extracting(Payment::getStatus).isEqualTo(PaymentStatus.CAPTURED));

        // Tahsilat isteği en az iki kez gitti (ilk cevap kayboldu), ama para yalnızca bir kez çekildi
        assertThat(bank.receivedKeys())
                .filteredOn(key -> key.equals("capture-authorize-" + orderId))
                .hasSizeGreaterThanOrEqualTo(2);
        assertThat(bank.chargesFor("authorize-" + orderId)).isEqualTo(1);
    }

    private UUID authorizeAndCapture(String customerId) {
        UUID orderId = UUID.randomUUID();
        send(orderId, "AuthorizePayment", """
                {"orderId":"%s","customerId":"%s","amountKurus":30000}""".formatted(orderId, customerId));
        send(orderId, "CapturePayment", """
                {"orderId":"%s"}""".formatted(orderId));
        return orderId;
    }

    private void send(UUID orderId, String type, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.commands", orderId.toString(), payload);
        record.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}