package com.gorkemuysal.food.notification;

import com.gorkemuysal.food.messaging.ProcessedMessageRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Geçici hata (sağlayıcı kapalı) ile kalıcı hatayı (bozuk mesaj) ayırıyoruz.
// Test süreleri kısa olsun diye bekleme aralıkları milisaniye düzeyinde.
@Import({TestcontainersConfiguration.class, NotificationFailureTest.Fakes.class})
@SpringBootTest(properties = {
        "notification.retry.initial-interval=100ms",
        "notification.retry.max-interval=400ms",
        "notification.retry.max-elapsed=1500ms"})
class NotificationFailureTest {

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

        List<ConsumerRecord<String, String>> forKey(UUID orderId) {
            return records.stream().filter(r -> r.key().equals(orderId.toString())).toList();
        }
    }

    @Autowired FakeProvider provider;
    @Autowired DeadLetters deadLetters;
    @Autowired ProcessedMessageRepository inbox;
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void brokenJson_goesToDltAtOnce_withoutRetry_andDoesNotBlockTheNextMessage() {
        UUID orderId = UUID.randomUUID();
        publish("OrderAccepted", orderId, "{this is not json");
        // Aynı anahtar → aynı partition: bozuk mesaj takılsaydı bu da arkasında beklerdi
        publish("OrderDelivered", orderId, """
                {"orderId":"%s","customerId":"lale"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(provider.phone).containsKey("notification:OrderDelivered:" + orderId));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(deadLetters.forKey(orderId)).hasSize(1));

        ConsumerRecord<String, String> dead = deadLetters.forKey(orderId).getFirst();
        assertThat(dead.value()).isEqualTo("{this is not json");
        assertThat(header(dead, "kafka_dlt-exception-cause-fqcn")).endsWith("MalformedEventException");
        // Kalıcı hata yeniden denenmez: sağlayıcıya hiç gitmedi
        assertThat(provider.attemptsFor("notification:OrderAccepted:" + orderId)).isZero();
    }

    @Test
    void missingCustomer_goesToDlt() {
        UUID orderId = UUID.randomUUID();
        publish("OrderAccepted", orderId, """
                {"orderId":"%s"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(deadLetters.forKey(orderId)).hasSize(1));
        assertThat(header(deadLetters.forKey(orderId).getFirst(), "kafka_dlt-exception-cause-fqcn"))
                .endsWith("MalformedEventException");
    }

    @Test
    void providerDownBriefly_retriedWithBackoff_customerNotifiedOnce() {
        UUID orderId = UUID.randomUUID();
        String key = "notification:OrderAccepted:" + orderId;
        provider.unavailableFor.put(key, 3);   // ilk 3 deneme başarısız

        publish("OrderAccepted", orderId, """
                {"orderId":"%s","customerId":"mert"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("OrderAccepted:" + orderId));
        assertThat(provider.attemptsFor(key)).isEqualTo(4);
        assertThat(provider.phone).containsKey(key);
        assertThat(deadLetters.forKey(orderId)).isEmpty();
    }

    @Test
    void providerDownTooLong_messageParkedInDlt_notLost() {
        UUID orderId = UUID.randomUUID();
        provider.down = true;
        try {
            publish("OrderAccepted", orderId, """
                    {"orderId":"%s","customerId":"nil"}""".formatted(orderId));

            await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                    assertThat(deadLetters.forKey(orderId)).hasSize(1));
        } finally {
            provider.down = false;
        }

        ConsumerRecord<String, String> dead = deadLetters.forKey(orderId).getFirst();
        // Geçici hata: önce birkaç kez beklenerek denendi, sonra park edildi. Neden de mesajın üstünde yazılı.
        assertThat(provider.attemptsFor("notification:OrderAccepted:" + orderId)).isGreaterThan(1);
        assertThat(header(dead, "kafka_dlt-exception-message")).contains("provider unavailable");
        assertThat(header(dead, "type")).isEqualTo("OrderAccepted");   // yeniden işlemek için gereken her şey duruyor
        assertThat(inbox.existsById("OrderAccepted:" + orderId)).isFalse();
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private void publish(String type, UUID orderId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>("order.events", orderId.toString(), payload);
        record.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}