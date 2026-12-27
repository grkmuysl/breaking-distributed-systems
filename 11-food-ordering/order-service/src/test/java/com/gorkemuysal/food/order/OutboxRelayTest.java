package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class OutboxRelayTest {

    @Autowired OrderService orderService;
    @Autowired OutboxEventRepository outbox;
    @Autowired ConsumerFactory<String, String> consumerFactory;

    @Test
    void relayPublishesCommandToKafka_andMarksEnvelope() {
        Order order = orderService.place("alice", "pizza-place", TestOrders.oneLine(25050));
        String key = order.getId().toString();

        // payment servisi gibi davranan bir dinleyici
        List<ConsumerRecord<String, String>> received = new ArrayList<>();
        try (Consumer<String, String> consumer = consumerFactory.createConsumer("test-payment", null)) {
            consumer.subscribe(List.of("payment.commands"));
            await().atMost(Duration.ofSeconds(15)).until(() -> {
                KafkaTestUtils.getRecords(consumer, Duration.ofMillis(500))
                        .forEach(r -> { if (key.equals(r.key())) received.add(r); });
                return !received.isEmpty();
            });
        }

        ConsumerRecord<String, String> record = received.getFirst();
        assertThat(record.value()).contains("25050");
        assertThat(new String(record.headers().lastHeader("type").value())).isEqualTo("AuthorizePayment");

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(outbox.findByAggregateId(order.getId()).getFirst().getPublishedAt()).isNotNull());
    }
}