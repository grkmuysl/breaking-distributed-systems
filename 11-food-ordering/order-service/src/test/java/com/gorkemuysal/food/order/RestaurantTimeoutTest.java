package com.gorkemuysal.food.order;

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
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = {"order.restaurant.timeout=2s", "order.timeout.check-ms=200"})
class RestaurantTimeoutTest {

    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired OutboxEventRepository outbox;
    @Autowired ProcessedMessageRepository inbox;
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void restaurantSilent_orderCancelledAfterDeadline_lateAcceptIgnored() {
        Order order = orderService.place("gina", "sleepy-kitchen", TestOrders.oneLine(25050));
        publish("payment.events", "PaymentAuthorized", order.getId(), """
                {"orderId":"%s","paymentId":"%s"}""".formatted(order.getId(), UUID.randomUUID()));

        // Restoran hiç cevap vermiyor: 2 sn sonra sipariş iptal
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(order.getId())).isEqualTo(OrderStatus.CANCELLED));

        // İptal ile birlikte: ödemeye "blokeyi kaldır", restorana "fişi iptal et"
        assertThat(typesInOutbox(order.getId())).containsExactlyInAnyOrder(
                "AuthorizePayment", "RequestRestaurantApproval", "ReleasePayment", "CancelTicket", "OrderCancelled");

        // Restoranın geç gelen "kabul"ü siparişi canlandırmamalı, tahsilat da başlatmamalı
        publish("restaurant.events", "RestaurantAccepted", order.getId(), """
                {"orderId":"%s"}""".formatted(order.getId()));
        await().atMost(Duration.ofSeconds(15)).until(() ->
                inbox.existsById("RestaurantAccepted:" + order.getId()));

        assertThat(statusOf(order.getId())).isEqualTo(OrderStatus.CANCELLED);
        assertThat(typesInOutbox(order.getId())).doesNotContain("CapturePayment");
    }

    private OrderStatus statusOf(UUID orderId) {
        return orders.findById(orderId).orElseThrow().getStatus();
    }

    private List<String> typesInOutbox(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(OutboxEvent::getType).toList();
    }

    private void publish(String topic, String type, UUID orderId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, orderId.toString(), payload);
        record.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}