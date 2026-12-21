package com.gorkemuysal.hotel.messaging;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.TimeUnit;

// P5'teki polling publisher
@Component
public class OutboxPublisher {

    private final OutboxEventRepository outbox;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxPublisher(OutboxEventRepository outbox, KafkaTemplate<String, String> kafkaTemplate) {
        this.outbox = outbox;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelayString = "${outbox.publisher.delay-ms:500}")
    @Transactional
    public void publishPending() throws Exception {
        for (OutboxEvent event : outbox.lockNextBatch(100)) {
            kafkaTemplate.send(KafkaTopics.BOOKING_EVENTS, event.getAggregateId(), event.getPayload())
                    .get(5, TimeUnit.SECONDS);
            event.markPublished();
        }
    }
}