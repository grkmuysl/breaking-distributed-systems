package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class RestaurantAcceptedTest {

    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired OutboxEventRepository outbox;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired TransactionTemplate tx;

    @Test
    void restaurantAccepts_orderAccepted_andCaptureRequestedOnce() {
        // Ödeme bloke edilmiş, sipariş restoranın cevabını bekliyor
        Order order = orderService.place("frank", "pizza-place", TestOrders.oneLine(25050));
        tx.executeWithoutResult(s ->
                orders.transition(order.getId(), OrderStatus.PAYMENT_PENDING, OrderStatus.AWAITING_RESTAURANT));

        // Restoran kabul ediyor; Kafka olayı iki kez teslim ediyor
        publishRestaurantAccepted(order.getId());
        publishRestaurantAccepted(order.getId());

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(orders.findById(order.getId()).orElseThrow().getStatus())
                        .isEqualTo(OrderStatus.ACCEPTED));

        // Kabul ile "tahsil et" ve "kurye bul" komutları birlikte yazılmış olmalı; ikinci kopya yeni komut üretmemeli
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                assertThat(typesInOutbox(order.getId()))
                        .containsExactlyInAnyOrder("AuthorizePayment", "CapturePayment", "FindCourier", "OrderAccepted"));
    }

    private List<String> typesInOutbox(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream()
                .sorted((a, b) -> a.getCreatedAt().compareTo(b.getCreatedAt()))
                .map(OutboxEvent::getType)
                .toList();
    }

    private void publishRestaurantAccepted(UUID orderId) {
        ProducerRecord<String, String> record = new ProducerRecord<>("restaurant.events", orderId.toString(),
                """
                {"orderId":"%s"}""".formatted(orderId));
        record.headers().add("type", "RestaurantAccepted".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}