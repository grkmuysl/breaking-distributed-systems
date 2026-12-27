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
class RefundTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired PaymentRepository payments;
    @Autowired FakeBank bank;

    @Test
    void alreadyCaptured_refundedOnce_evenIfCommandArrivesTwice() {
        UUID orderId = authorizeAndCapture("frank");
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(PaymentStatus.CAPTURED));

        send(orderId, "RefundPayment", """
                {"orderId":"%s"}""".formatted(orderId));
        send(orderId, "RefundPayment", """
                {"orderId":"%s"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(PaymentStatus.REFUNDED));
        assertThat(bank.chargesFor("authorize-" + orderId)).isEqualTo(1);
        assertThat(bank.refundsFor("authorize-" + orderId)).isEqualTo(1);
    }

    @Test
    void refundRequestedWhileCaptureInFlight_refundStartsAfterCaptureCompletes() {
        // Bankanın ilk tahsilat cevabı 5 sn gecikiyor: iade komutu geldiğinde ödeme hâlâ CAPTURING
        UUID orderId = authorizeAndCapture("slow-capture");
        send(orderId, "RefundPayment", """
                {"orderId":"%s"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(PaymentStatus.REFUNDED));
        // Önce tahsil edildi, sonra tam bir kez iade edildi: müşterinin parası geri döndü
        assertThat(bank.chargesFor("authorize-" + orderId)).isEqualTo(1);
        assertThat(bank.refundsFor("authorize-" + orderId)).isEqualTo(1);
    }

    private PaymentStatus statusOf(UUID orderId) {
        // Kayıt henüz yoksa AssertionError: await() bunu "tekrar dene" sayar (NoSuchElementException saymaz)
        return assertThat(payments.findByOrderId(orderId)).singleElement().actual().getStatus();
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