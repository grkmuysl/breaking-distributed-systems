package com.gorkemuysal.food.notification;

import com.gorkemuysal.food.messaging.ProcessedMessageRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import({TestcontainersConfiguration.class, NotificationTest.Fakes.class})
@SpringBootTest
class NotificationTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Fakes {
        @Bean
        @Primary
        FakeProvider fakeProvider() {
            return new FakeProvider();
        }

        // order.events'in sahibi order; testte order olmadığı için topic'i burada açıyoruz
        @Bean
        NewTopic orderEvents() {
            return TopicBuilder.name("order.events").partitions(3).replicas(1).build();
        }
    }

    @Autowired FakeProvider provider;
    @Autowired ProcessedMessageRepository inbox;
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void orderAccepted_customerNotified() {
        UUID orderId = UUID.randomUUID();
        publish("OrderAccepted", orderId, """
                {"orderId":"%s","customerId":"lale"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(provider.phone.get(keyOf("OrderAccepted", orderId))).startsWith("lale: "));
    }

    @Test
    void orderCancelled_customerToldWhy() {
        UUID orderId = UUID.randomUUID();
        publish("OrderCancelled", orderId, """
                {"orderId":"%s","customerId":"mert","reason":"NO_COURIER"}""".formatted(orderId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(provider.phone.get(keyOf("OrderCancelled", orderId))).contains("kurye bulunamadı"));
    }

    @Test
    void sameEventTwice_customerNotifiedOnce_providerAskedOnce() {
        UUID orderId = UUID.randomUUID();
        String event = """
                {"orderId":"%s","customerId":"nil"}""".formatted(orderId);
        publish("OrderDelivered", orderId, event);
        publish("OrderDelivered", orderId, event);

        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("OrderDelivered:" + orderId));
        // İkinci kopya inbox'ta yakalanır: sağlayıcıya hiç gitmez
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(provider.attemptsFor(keyOf("OrderDelivered", orderId))).isEqualTo(1));
    }

    @Test
    void providerResponseLost_retriedWithSameKey_customerGetsItOnce() {
        UUID orderId = UUID.randomUUID();
        provider.loseResponseOnce.add(keyOf("OrderCourierAssigned", orderId));

        publish("OrderCourierAssigned", orderId, """
                {"orderId":"%s","customerId":"oya"}""".formatted(orderId));

        // Önce gönder, sonra kaydet: cevap kaybolunca kayıt yapılmadı, mesaj yeniden işlendi
        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("OrderCourierAssigned:" + orderId));
        assertThat(provider.attemptsFor(keyOf("OrderCourierAssigned", orderId))).isEqualTo(2);
        // İki deneme de AYNI anahtarla gitti: sağlayıcı ikinciyi tanıdı, müşteriye tek bildirim düştü
        assertThat(provider.phone).containsKey(keyOf("OrderCourierAssigned", orderId));
        assertThat(provider.phone.keySet()).filteredOn(k -> k.contains(orderId.toString())).hasSize(1);
    }

    @Test
    void eventsInOrder_customerToldEachStep() {
        UUID orderId = UUID.randomUUID();
        String event = """
                {"orderId":"%s","customerId":"pelin"}""".formatted(orderId);
        publish("OrderAccepted", orderId, event);
        publish("OrderCourierAssigned", orderId, event);
        publish("OrderDelivered", orderId, event);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(provider.phone).containsKeys(
                        keyOf("OrderAccepted", orderId),
                        keyOf("OrderCourierAssigned", orderId),
                        keyOf("OrderDelivered", orderId)));
    }

    @Test
    void staleEvent_afterLaterStage_notSent() {
        UUID orderId = UUID.randomUUID();
        String event = """
                {"orderId":"%s","customerId":"rana"}""".formatted(orderId);
        // "Kabul edildi" DLT'de bekledi, sonra yeniden işlendi: "teslim edildi"nin ARKASINDAN geliyor
        publish("OrderDelivered", orderId, event);
        publish("OrderAccepted", orderId, event);

        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("OrderAccepted:" + orderId));
        // Müşteri teslimattan sonra "siparişin hazırlanıyor" görmemeli; tekrar denenmesin diye yine de kaydedildi
        assertThat(provider.phone).containsKey(keyOf("OrderDelivered", orderId));
        assertThat(provider.attemptsFor(keyOf("OrderAccepted", orderId))).isZero();
    }


    private static String keyOf(String type, UUID orderId) {
        return "notification:" + type + ":" + orderId;
    }

    private void publish(String type, UUID orderId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>("order.events", orderId.toString(), payload);
        record.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}