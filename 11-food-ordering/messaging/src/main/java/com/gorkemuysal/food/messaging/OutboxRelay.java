package com.gorkemuysal.food.messaging;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
class OutboxRelay {

    private final OutboxEventRepository outbox;
    private final KafkaTemplate<String, String> kafka;

    OutboxRelay(OutboxEventRepository outbox, KafkaTemplate<String, String> kafka) {
        this.outbox = outbox;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelayString = "${outbox.relay.delay-ms:500}")
    void publishPending() {
        for (OutboxEvent event : outbox.findTop100ByPublishedAtIsNullOrderByCreatedAtAsc()) {
            ProducerRecord<String, String> record = new ProducerRecord<>(
                    event.getTopic(), event.getAggregateId().toString(), event.getPayload());
            record.headers().add("type", event.getType().getBytes(StandardCharsets.UTF_8));

            // Mesaj yazıldığı andaki izleme bağlamı: dinleyen servis aynı trace'e devam eder
            if (event.getTraceparent() != null) {
                record.headers().add("traceparent", event.getTraceparent().getBytes(StandardCharsets.UTF_8));
            }

            // Kafka "aldım" diyene kadar bekle. Hata olursa döngü burada kırılır,
            // kalan zarflar sırasını bozmadan bir sonraki turda denenir.
            kafka.send(record).join();

            event.markPublished();
            outbox.save(event);   // her zarf kendi işleminde damgalanır
        }
    }
}