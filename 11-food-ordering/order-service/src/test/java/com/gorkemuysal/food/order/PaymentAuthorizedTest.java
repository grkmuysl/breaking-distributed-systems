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
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class PaymentAuthorizedTest {

    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired OutboxEventRepository outbox;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired TransactionTemplate tx;
    @Autowired ProcessedMessageRepository inbox;

    @Test
    void paymentAuthorized_movesOrderToRestaurant() {
        Order order = orderService.place("alice", "pizza-place", 25050);

        publishPaymentAuthorized(order.getId());

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(order.getId())).isEqualTo(OrderStatus.AWAITING_RESTAURANT));
        assertThat(typesInOutbox(order.getId())).contains("RequestRestaurantApproval");
    }

    @Test
    void paymentAuthorizedAfterCancel_keepsCancelled_andReleasesHold() {
        Order order = orderService.place("bob", "pizza-place", 18000);
        // Sipariş, ödeme cevabı gelmeden iptal edildi (ileride bunu zamanlayıcı yapacak)
        tx.executeWithoutResult(s -> orders.transition(order.getId(), OrderStatus.PAYMENT_PENDING, OrderStatus.CANCELLED));

        // ...ve geç kalmış "bloke edildi" haberi şimdi geliyor
        publishPaymentAuthorized(order.getId());

        // order mesajı işleyene kadar bekle (inbox'a düştüyse işlenmiştir)
        await().atMost(Duration.ofSeconds(15)).until(() ->
                inbox.existsById("PaymentAuthorized:" + order.getId()));

        assertThat(statusOf(order.getId())).isEqualTo(OrderStatus.CANCELLED);
        assertThat(typesInOutbox(order.getId()))
                .doesNotContain("RequestRestaurantApproval")   // restoran iptal edilmiş siparişi görmemeli
                .contains("ReleasePayment");                     // tutulan para serbest bırakılmalı (D5)
    }

    private OrderStatus statusOf(UUID orderId) {
        return orders.findById(orderId).orElseThrow().getStatus();
    }

    private List<String> typesInOutbox(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(OutboxEvent::getType).toList();
    }

    private void publishPaymentAuthorized(UUID orderId) {
        String payload = """
                {"orderId":"%s","paymentId":"%s"}""".formatted(orderId, UUID.randomUUID());
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.events", orderId.toString(), payload);
        record.headers().add("type", "PaymentAuthorized".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}