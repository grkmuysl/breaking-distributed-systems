package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.web.client.RestClient;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Kaos 1: sipariş verilirken Kafka cevap vermiyor.
// Beklenti: müşteri bunu fark etmez; komut outbox'ta bekler; Kafka dönünce TAM BİR KEZ gider.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class KafkaOutageTest {

    @LocalServerPort int port;
    @Autowired KafkaContainer kafkaContainer;
    @Autowired MenuCopyRepository menuCopy;
    @Autowired OutboxEventRepository outbox;
    @Autowired ConsumerFactory<String, String> consumerFactory;

    @Test
    void kafkaDown_orderStillAccepted_commandWaitsInOutbox_sentExactlyOnceAfterRecovery() throws Exception {
        UUID pizza = UUID.randomUUID();
        menuCopy.save(new MenuCopyItem(pizza, "pizza-place", "Margherita", 18000));

        // Kafka'yı dondur: süreç yaşıyor ama hiçbir isteğe cevap vermiyor (ağ kopması gibi)
        pauseKafka();
        UUID orderId;
        try {
            Instant start = Instant.now();
            var response = RestClient.create("http://localhost:" + port)
                    .post().uri("/orders")
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("Idempotency-Key", UUID.randomUUID().toString())
                    .body("""
                            {"customerId":"deniz","restaurantId":"pizza-place","expectedTotalKurus":18000,
                             "lines":[{"itemId":"%s","quantity":1}]}""".formatted(pizza))
                    .retrieve().toEntity(String.class);

            // 1) Müşteri hızlıca 201 alır: sipariş isteği Kafka'ya hiç dokunmaz
            assertThat(response.getStatusCode()).isEqualTo(HttpStatusCode.valueOf(201));
            assertThat(Duration.between(start, Instant.now())).isLessThan(Duration.ofSeconds(3));
            orderId = UUID.fromString(response.getBody().replaceAll(".*\"id\":\"([^\"]+)\".*", "$1"));

            // 2) Kafka kapalıyken komut outbox'ta "gönderilmedi" olarak bekler
            Thread.sleep(5_000);
            assertThat(authorizeRow(orderId).getPublishedAt()).isNull();
        } finally {
            unpauseKafka();
        }

        // 3) Kafka dönünce relay komutu gönderir ve damgalar
        await().atMost(Duration.ofSeconds(90)).untilAsserted(() ->
                assertThat(authorizeRow(orderId).getPublishedAt()).isNotNull());

        // 4) Komut konuya TAM BİR KEZ düşer (kopya yok)
        String key = orderId.toString();
        List<ConsumerRecord<String, String>> received = new ArrayList<>();
        try (Consumer<String, String> consumer = consumerFactory.createConsumer("test-outage", null)) {
            consumer.subscribe(List.of("payment.commands"));
            await().atMost(Duration.ofSeconds(15)).until(() -> {
                KafkaTestUtils.getRecords(consumer, Duration.ofMillis(500))
                        .forEach(r -> { if (key.equals(r.key())) received.add(r); });
                return !received.isEmpty();
            });
            // Geç gelen bir kopya var mı diye biraz daha dinle
            KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(3))
                    .forEach(r -> { if (key.equals(r.key())) received.add(r); });
        }
        assertThat(received).hasSize(1);
    }

    private OutboxEvent authorizeRow(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream()
                .filter(e -> e.getType().equals("AuthorizePayment")).findFirst().orElseThrow();
    }

    private void pauseKafka() {
        kafkaContainer.getDockerClient().pauseContainerCmd(kafkaContainer.getContainerId()).exec();
    }

    private void unpauseKafka() {
        kafkaContainer.getDockerClient().unpauseContainerCmd(kafkaContainer.getContainerId()).exec();
    }
}