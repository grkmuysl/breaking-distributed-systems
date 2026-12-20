package com.gorkemuysal.loyalty;

import com.gorkemuysal.loyalty.ledger.PointsLedgerRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "loyalty.awarder=ledger")
@DirtiesContext
class LedgerConsumerTest {

    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired PointsLedgerRepository ledger;
    @Autowired CrashSimulator crashSimulator;

    @Test
    void crashAfterDbCommit_messageRedelivered_pointsAddedOnce() throws Exception {
        crashSimulator.crashAfterDbCommitOnce();
        OrderPaid event = new OrderPaid(UUID.randomUUID().toString(), "order-1", "bob");

        kafkaTemplate.send(KafkaTopics.ORDER_PAID, event.userId(), event.toPayload()).get();

        await().atMost(Duration.ofSeconds(30)).until(() -> ledger.balanceOf("bob") == 10);
        Thread.sleep(2000);
        assertThat(ledger.balanceOf("bob")).isEqualTo(10);
    }

    @Test
    void sameOrderWithNewEventId_pointsAddedOnce() throws Exception {
        for (int i = 0; i < 2; i++) {
            OrderPaid event = new OrderPaid(UUID.randomUUID().toString(), "order-3", "dave");
            kafkaTemplate.send(KafkaTopics.ORDER_PAID, event.userId(), event.toPayload()).get();
        }

        await().atMost(Duration.ofSeconds(30)).until(() -> ledger.balanceOf("dave") == 10);
        Thread.sleep(2000);
        assertThat(ledger.balanceOf("dave")).isEqualTo(10);   // iş anahtarı (order_id) yakaladı
    }

    @Test
    void differentOrders_eachAwarded() throws Exception {
        for (int i = 1; i <= 3; i++) {
            OrderPaid event = new OrderPaid(UUID.randomUUID().toString(), "order-erin-" + i, "erin");
            kafkaTemplate.send(KafkaTopics.ORDER_PAID, event.userId(), event.toPayload()).get();
        }

        await().atMost(Duration.ofSeconds(30)).until(() -> ledger.balanceOf("erin") == 30);
    }
}