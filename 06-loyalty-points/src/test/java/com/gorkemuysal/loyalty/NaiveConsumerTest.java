package com.gorkemuysal.loyalty;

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
@SpringBootTest(properties = "loyalty.awarder=naive")
@DirtiesContext
class NaiveConsumerTest {

    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired LoyaltyAccountRepository accountRepository;
    @Autowired CrashSimulator crashSimulator;

    @Test
    void crashAfterDbCommit_messageRedelivered_pointsAddedTwice() throws Exception {
        crashSimulator.crashAfterDbCommitOnce();

        // order-service gibi: tek bir OrderPaid olayı
        OrderPaid event = new OrderPaid(UUID.randomUUID().toString(), "order-1", "alice");
        kafkaTemplate.send(KafkaTopics.ORDER_PAID, event.userId(), event.toPayload()).get();

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(accountRepository.findById("alice"))
                        .hasValueSatisfying(a -> assertThat(a.getPoints()).isEqualTo(20)));   // 10 olmalıydı!

        Thread.sleep(2000);   // üçüncü bir teslimat gelmediğinden emin ol
        assertThat(accountRepository.findById("alice").orElseThrow().getPoints()).isEqualTo(20);
    }
}