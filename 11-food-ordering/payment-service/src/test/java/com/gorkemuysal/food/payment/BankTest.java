package com.gorkemuysal.food.payment;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import com.gorkemuysal.food.messaging.ProcessedMessageRepository;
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
@SpringBootTest
class BankTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired PaymentRepository payments;
    @Autowired OutboxEventRepository outbox;
    @Autowired ProcessedMessageRepository inbox;
    @Autowired FakeBank bank;

    @Test
    void approvedCard_authorizesWithOrderDerivedKey() {
        UUID orderId = authorize("alice");

        assertThat(bank.receivedKeys()).contains("authorize-" + orderId);
        assertThat(payments.findByOrderId(orderId).getFirst().getStatus()).isEqualTo(PaymentStatus.AUTHORIZED);
        assertThat(outbox.findByAggregateId(orderId)).extracting(OutboxEvent::getType).containsExactly("PaymentAuthorized");
    }

    @Test
    void declinedCard_recordsDeclined_andTellsOrder() {
        UUID orderId = authorize("declined-card");

        assertThat(payments.findByOrderId(orderId).getFirst().getStatus()).isEqualTo(PaymentStatus.DECLINED);
        assertThat(outbox.findByAggregateId(orderId)).extracting(OutboxEvent::getType).containsExactly("PaymentDeclined");
    }

    private UUID authorize(String customerId) {
        UUID orderId = UUID.randomUUID();
        String payload = """
                {"orderId":"%s","customerId":"%s","amountKurus":25050}""".formatted(orderId, customerId);
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.commands", orderId.toString(), payload);
        record.headers().add("type", "AuthorizePayment".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();

        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("AuthorizePayment:" + orderId));
        return orderId;
    }
}