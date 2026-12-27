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
@SpringBootTest
class DuplicateCommandTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired PaymentRepository payments;
    @Autowired OutboxEventRepository outbox;

    @Test
    void sameCommandTwice_authorizesOnce_andRepliesOnce() {
        UUID orderId = UUID.randomUUID();
        String payload = """
                {"orderId":"%s","customerId":"alice","amountKurus":25050}""".formatted(orderId);

        // relay'in "gönderdi ama damgalayamadı" senaryosu: aynı zarf iki kez gelir
        send(orderId, payload);
        send(orderId, payload);

        await().atMost(Duration.ofSeconds(15)).until(() -> !payments.findByOrderId(orderId).isEmpty());
        // 2 saniye boyunca tek ödeme ve tek cevap olarak kalmalı: ikinci kopya hiçbir şey yapmamalı
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(payments.findByOrderId(orderId)).hasSize(1);
            assertThat(outbox.findByAggregateId(orderId))
                    .singleElement()
                    .satisfies(event -> {
                        assertThat(event.getTopic()).isEqualTo("payment.events");
                        assertThat(event.getType()).isEqualTo("PaymentAuthorized");
                    });
        });
    }

    private void send(UUID orderId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.commands", orderId.toString(), payload);
        record.headers().add("type", "AuthorizePayment".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}