package com.gorkemuysal.loyalty;

import com.gorkemuysal.loyalty.inbox.ProcessedMessageRepository;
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
@SpringBootTest(properties = "loyalty.awarder=inbox")
@DirtiesContext
class InboxConsumerTest {

    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired LoyaltyAccountRepository accountRepository;
    @Autowired ProcessedMessageRepository processedMessages;
    @Autowired CrashSimulator crashSimulator;

    @Test
    void crashAfterDbCommit_messageRedelivered_pointsAddedOnce() throws Exception {
        crashSimulator.crashAfterDbCommitOnce();
        OrderPaid event = new OrderPaid(UUID.randomUUID().toString(), "order-1", "bob");

        kafkaTemplate.send(KafkaTopics.ORDER_PAID, event.userId(), event.toPayload()).get();

        // Mesaj iki kez geldi ama ikincisi inbox'ta yakalandı
        await().atMost(Duration.ofSeconds(30))
                .until(() -> processedMessages.existsById(event.eventId()));
        Thread.sleep(2000);
        assertThat(accountRepository.findById("bob").orElseThrow().getPoints()).isEqualTo(10);
    }

    @Test
    void sameEventPublishedThreeTimes_pointsAddedOnce() throws Exception {
        OrderPaid event = new OrderPaid(UUID.randomUUID().toString(), "order-2", "carol");

        // Producer tarafı duplicate (P5'teki publisher çökmesi gibi)
        for (int i = 0; i < 3; i++) {
            kafkaTemplate.send(KafkaTopics.ORDER_PAID, event.userId(), event.toPayload()).get();
        }

        await().atMost(Duration.ofSeconds(30))
                .until(() -> processedMessages.existsById(event.eventId()));
        Thread.sleep(2000);
        assertThat(accountRepository.findById("carol").orElseThrow().getPoints()).isEqualTo(10);
    }

    @Test
    void sameOrderWithNewEventId_pointsAddedTwice() throws Exception {
        // order-service aynı siparişi yeni bir eventId ile tekrar yayınladı
        // (ör. retry'da UUID'yi yeniden üretiyor ya da olay elle tekrar gönderildi)
        for (int i = 0; i < 2; i++) {
            OrderPaid event = new OrderPaid(UUID.randomUUID().toString(), "order-3", "dave");
            kafkaTemplate.send(KafkaTopics.ORDER_PAID, event.userId(), event.toPayload()).get();
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(accountRepository.findById("dave"))
                        .hasValueSatisfying(a -> assertThat(a.getPoints()).isEqualTo(20)));   // inbox bunu yakalayamadı
    }
}