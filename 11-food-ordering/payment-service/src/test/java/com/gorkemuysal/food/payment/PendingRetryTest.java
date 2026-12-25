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
@SpringBootTest(properties = {"bank.timeout=1s", "payment.retry.backoff=2s", "payment.retry.delay-ms=200"})
class PendingRetryTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired PaymentRepository payments;
    @Autowired OutboxEventRepository outbox;
    @Autowired FakeBank bank;

    @Test
    void lostBankAnswer_isRecoveredByAskingAgainWithSameKey() {
        UUID orderId = UUID.randomUUID();
        String payload = """
                {"orderId":"%s","customerId":"slow-bank","amountKurus":25050}""".formatted(orderId);
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.commands", orderId.toString(), payload);
        record.headers().add("type", "AuthorizePayment".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();

        // İlk cevap kayboldu (1 sn'de gelmedi). Birkaç saniye sonra aynı anahtarla yeniden sorulunca
        // banka ilk kararını hemen söyler ve ödeme çözülür.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(payments.findByOrderId(orderId))
                        .singleElement()
                        .extracting(Payment::getStatus)
                        .isEqualTo(PaymentStatus.AUTHORIZED));

        // order'a tek bir "onaylandı" olayı gider
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                assertThat(outbox.findByAggregateId(orderId))
                        .extracting(OutboxEvent::getType)
                        .containsExactly("PaymentAuthorized"));

        // Bankaya en az iki kez soruldu, hep aynı anahtarla: banka bunu tek işlem sayar
        assertThat(bank.receivedKeys())
                .filteredOn(key -> key.equals("authorize-" + orderId))
                .hasSizeGreaterThanOrEqualTo(2);
    }
}