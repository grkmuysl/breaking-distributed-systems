package com.gorkemuysal.loyalty;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class PoisonMessageTests {

    static final String POISON = "this-is-not-an-order-event";

    // Her senaryo: önce zehirli mesaj, arkasından aynı partition'a düzgün bir mesaj
    static OrderPaid sendPoisonThenValid(KafkaTemplate<String, String> kafkaTemplate, String userId) throws Exception {
        kafkaTemplate.send(KafkaTopics.ORDER_PAID, userId, POISON).get();
        OrderPaid valid = new OrderPaid(UUID.randomUUID().toString(), "order-" + userId, userId);
        kafkaTemplate.send(KafkaTopics.ORDER_PAID, userId, valid.toPayload()).get();
        return valid;
    }

    @Nested
    @Import(TestcontainersConfiguration.class)
    @SpringBootTest(properties = "loyalty.kafka.error-handling=retry-forever")
    @DirtiesContext
    class RetryForever {

        @Autowired KafkaTemplate<String, String> kafkaTemplate;
        @Autowired OrderPaidListener listener;
        @Autowired LoyaltyAccountRepository accountRepository;

        @Test
        void poisonMessageBlocksPartition() throws Exception {
            sendPoisonThenValid(kafkaTemplate, "frank");

            Thread.sleep(4000);
            int after4s = listener.deliveriesOf(POISON);
            Thread.sleep(4000);
            int after8s = listener.deliveriesOf(POISON);
            System.out.println("retry-forever: poison delivered " + after4s + " times after 4 s, " + after8s + " after 8 s");

            assertThat(after8s).isGreaterThan(after4s);                  // hâlâ deniyor, vazgeçmiyor
            assertThat(accountRepository.findById("frank")).isEmpty();   // arkadaki düzgün mesaj hiç işlenmedi
        }
    }

    @Nested
    @Import(TestcontainersConfiguration.class)
    @SpringBootTest(properties = "loyalty.kafka.error-handling=spring-default")
    @DirtiesContext
    class SpringDefault {

        @Autowired KafkaTemplate<String, String> kafkaTemplate;
        @Autowired OrderPaidListener listener;
        @Autowired LoyaltyAccountRepository accountRepository;

        @Test
        void poisonMessageSkippedAfterTenAttempts_andLost() throws Exception {
            sendPoisonThenValid(kafkaTemplate, "grace");

            await().atMost(Duration.ofSeconds(30)).until(() -> accountRepository.findById("grace").isPresent());
            System.out.println("spring-default: poison delivered " + listener.deliveriesOf(POISON) + " times, then skipped");

            assertThat(listener.deliveriesOf(POISON)).isEqualTo(10);   // 1 deneme + 9 retry, sonra sadece bir ERROR logu
        }
    }

    @Nested
    @Import(TestcontainersConfiguration.class)
    @SpringBootTest(properties = "loyalty.kafka.error-handling=dlt")
    @DirtiesContext
    class DeadLetterTopic {

        @Autowired KafkaTemplate<String, String> kafkaTemplate;
        @Autowired OrderPaidListener listener;
        @Autowired LoyaltyAccountRepository accountRepository;
        @Autowired ConsumerFactory<String, String> consumerFactory;
        @Autowired CrashSimulator crashSimulator;

        @Test
        void poisonMessageGoesToDlt_validMessageProcessed() throws Exception {
            sendPoisonThenValid(kafkaTemplate, "heidi");

            await().atMost(Duration.ofSeconds(30)).until(() -> accountRepository.findById("heidi").isPresent());
            assertThat(listener.deliveriesOf(POISON)).isEqualTo(1);   // not-retryable: tek denemede DLT'ye

            try (Consumer<String, String> dltConsumer = consumerFactory.createConsumer("dlt-inspector", null)) {
                dltConsumer.subscribe(List.of(KafkaTopics.ORDER_PAID_DLT));
                ConsumerRecord<String, String> dead = KafkaTestUtils.getSingleRecord(dltConsumer, KafkaTopics.ORDER_PAID_DLT, Duration.ofSeconds(10));

                assertThat(dead.value()).isEqualTo(POISON);
                String reason = new String(dead.headers().lastHeader("kafka_dlt-exception-message").value(), StandardCharsets.UTF_8);
                String originalOffset = String.valueOf(java.nio.ByteBuffer.wrap(dead.headers().lastHeader("kafka_dlt-original-offset").value()).getLong());
                System.out.println("DLT record: value=" + dead.value() + ", original offset=" + originalOffset + ", reason=" + reason);
                assertThat(reason).contains("Expected 'eventId,orderId,userId'");
            }
        }

        @Test
        void transientFailureIsRetried_notSentToDlt() throws Exception {
            crashSimulator.crashAfterDbCommitOnce();   // geçici hata: bir kez patlar
            OrderPaid event = new OrderPaid(UUID.randomUUID().toString(), "order-ivan", "ivan");
            kafkaTemplate.send(KafkaTopics.ORDER_PAID, event.userId(), event.toPayload()).get();

            await().atMost(Duration.ofSeconds(30)).until(() -> listener.deliveriesOf(event.toPayload()) == 2);
            Thread.sleep(1000);
            assertThat(accountRepository.findById("ivan").orElseThrow().getPoints()).isEqualTo(10);   // inbox duplicate'i yuttu
        }
    }
}