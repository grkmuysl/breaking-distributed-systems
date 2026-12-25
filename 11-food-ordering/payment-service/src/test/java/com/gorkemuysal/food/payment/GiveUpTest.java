package com.gorkemuysal.food.payment;

import com.gorkemuysal.food.messaging.OutboxEvent;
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
@SpringBootTest(properties = {"bank.timeout=1s", "payment.retry.backoff=1s", "payment.retry.delay-ms=200",
        "payment.pending.give-up-after=4s"})
class GiveUpTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired PaymentRepository payments;
    @Autowired OutboxEventRepository outbox;
    @Autowired FakeBank bank;

    @Test
    void bankNeverAnswers_afterDeadline_paymentIsAbandonedAndHoldReleased() {
        UUID orderId = UUID.randomUUID();
        String payload = """
                {"orderId":"%s","customerId":"dead-bank","amountKurus":25050}""".formatted(orderId);
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.commands", orderId.toString(), payload);
        record.headers().add("type", "AuthorizePayment".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();

        // 4 sn boyunca sonuç öğrenilemedi: vazgeçildi ve bankaya koşulsuz "blokeyi kaldır" dendi
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(payments.findByOrderId(orderId))
                        .singleElement()
                        .extracting(Payment::getStatus)
                        .isEqualTo(PaymentStatus.RELEASED));
        assertThat(bank.releasedAuthorizations()).contains("authorize-" + orderId);

        // order'a tek bir olay gider: "ödeme başarısız" (ne onay ne ret)
        assertThat(outbox.findByAggregateId(orderId))
                .extracting(OutboxEvent::getType)
                .containsExactly("PaymentFailed");

        // Vazgeçtikten sonra bankaya bir daha "ödeme al" diye sorulmuyor
        long askedSoFar = bank.receivedKeys().stream().filter(k -> k.equals("authorize-" + orderId)).count();
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                assertThat(bank.receivedKeys().stream().filter(k -> k.equals("authorize-" + orderId)).count())
                        .isEqualTo(askedSoFar));
    }
}