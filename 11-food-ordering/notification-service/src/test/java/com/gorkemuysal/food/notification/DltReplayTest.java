package com.gorkemuysal.food.notification;

import com.gorkemuysal.food.messaging.ProcessedMessageRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.client.RestClient;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import({TestcontainersConfiguration.class, DltReplayTest.Fakes.class})
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "notification.retry.initial-interval=100ms",
        "notification.retry.max-interval=400ms",
        "notification.retry.max-elapsed=1500ms"})
class DltReplayTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Fakes {
        @Bean
        @Primary
        FakeProvider fakeProvider() {
            return new FakeProvider();
        }

        @Bean
        NewTopic orderEvents() {
            return TopicBuilder.name("order.events").partitions(3).replicas(1).build();
        }

        @Bean
        DeadLetters deadLetters() {
            return new DeadLetters();
        }
    }

    // Testin gözü: DLT'ye düşen mesajları toplar
    static class DeadLetters {
        final List<ConsumerRecord<String, String>> records = new CopyOnWriteArrayList<>();

        @KafkaListener(topics = "order.events-dlt", groupId = "test-dead-letters")
        void on(ConsumerRecord<String, String> record) {
            records.add(record);
        }

        long countFor(UUID orderId) {
            return records.stream().filter(r -> r.key().equals(orderId.toString())).count();
        }
    }

    @LocalServerPort int port;
    @Autowired FakeProvider provider;
    @Autowired DeadLetters deadLetters;
    @Autowired ProcessedMessageRepository inbox;
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void providerBack_replayDeliversParkedMessages_butNotBrokenOnes_andOnlyOnce() {
        UUID parked = UUID.randomUUID();
        UUID broken = UUID.randomUUID();
        provider.down = true;
        try {
            publish("OrderAccepted", parked, """
                    {"orderId":"%s","customerId":"sena"}""".formatted(parked));
            publish("OrderAccepted", broken, "{broken");
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(deadLetters.countFor(parked)).isEqualTo(1);
                assertThat(deadLetters.countFor(broken)).isEqualTo(1);
            });
        } finally {
            provider.down = false;   // sağlayıcı geri geldi
        }

        // Operatör DLT'yi boşaltıyor: yalnızca geçici hatayla düşen mesaj geri yazılır
        assertThat(replay()).isEqualTo(1);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(provider.phone).containsKey("notification:OrderAccepted:" + parked));
        assertThat(provider.attemptsFor("notification:OrderAccepted:" + broken)).isZero();

        // İkinci kez basılırsa aynı mesajlar tekrar geri yazılmaz
        assertThat(replay()).isZero();
    }

    @Test
    void replayWhileProviderStillDown_messageReturnsToDlt_notLost() {
        UUID orderId = UUID.randomUUID();
        provider.down = true;
        try {
            publish("OrderAccepted", orderId, """
                    {"orderId":"%s","customerId":"tuna"}""".formatted(orderId));
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                    assertThat(deadLetters.countFor(orderId)).isEqualTo(1));

            // Erken basıldı: sağlayıcı hâlâ kapalı. Mesaj yine denenir ve DLT'ye geri düşer.
            assertThat(replay()).isEqualTo(1);
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                    assertThat(deadLetters.countFor(orderId)).isEqualTo(2));
        } finally {
            provider.down = false;
        }

        // Sağlayıcı geldikten sonra bir tur daha: bu kez ulaşır
        assertThat(replay()).isEqualTo(1);
        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("OrderAccepted:" + orderId));
        assertThat(provider.phone).containsKey("notification:OrderAccepted:" + orderId);
    }

    @SuppressWarnings("unchecked")
    private int replay() {
        Map<String, Object> body = RestClient.create("http://localhost:" + port)
                .post().uri("/admin/dlt/replay")
                .retrieve().body(Map.class);
        return ((Number) body.get("replayed")).intValue();
    }

    private void publish(String type, UUID orderId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>("order.events", orderId.toString(), payload);
        record.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}