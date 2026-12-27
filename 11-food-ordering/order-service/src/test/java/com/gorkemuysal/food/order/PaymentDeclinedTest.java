package com.gorkemuysal.food.order;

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
class PaymentDeclinedTest {

    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired ProcessedMessageRepository inbox;
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void declinedCard_cancelsOrder() {
        Order order = orderService.place("carol", "pizza-place", TestOrders.oneLine(25050));

        ProducerRecord<String, String> record = new ProducerRecord<>("payment.events", order.getId().toString(),
                """
                {"orderId":"%s"}""".formatted(order.getId()));
        record.headers().add("type", "PaymentDeclined".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();

        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("PaymentDeclined:" + order.getId()));
        assertThat(orders.findById(order.getId()).orElseThrow().getStatus()).isEqualTo(OrderStatus.CANCELLED);
    }
}