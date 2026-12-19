package com.gorkemuysal.outbox.outbox;

import com.gorkemuysal.outbox.CrashSimulator;
import com.gorkemuysal.outbox.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final CrashSimulator crashSimulator;

    public OutboxPublisher(OutboxEventRepository outboxEventRepository, KafkaTemplate<String, String> kafkaTemplate , CrashSimulator crashSimulator) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.crashSimulator = crashSimulator;
    }

    @Scheduled(fixedDelayString = "${outbox.publisher.delay-ms:500}",
            initialDelayString = "${outbox.publisher.initial-delay-ms:0}")
    @Transactional
    public void publishPending() throws Exception {
        List<OutboxEvent> pending = outboxEventRepository.lockNextBatch(100);

        for (OutboxEvent event : pending) {
            kafkaTemplate.send(KafkaTopics.USER_REGISTERED, event.getAggregateId(), event.getPayload())
                    .get(5, TimeUnit.SECONDS);   // Kafka aldı mı? Almadıysa exception → rollback → sonra tekrar dene
            crashSimulator.afterSend();          // ← Kafka aldı, ama henüz "yayınlandı" diye işaretlenmedi
            event.markPublished();               // dirty checking: commit'te UPDATE olur
            log.info("Published outbox event {} ({})", event.getId(), event.getType());
        }
    }
}