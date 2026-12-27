package com.gorkemuysal.food.notification;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

// DLT'de park edilmiş mesajları order.events'e geri yazar; normal listener onları yeni mesaj gibi işler.
// Güvenli çünkü: inbox tekrarı eler, sağlayıcı anahtarı tanır, aşama kontrolü bayat olayı durdurur.
@Component
class DltReplayer {

    private static final Logger log = LoggerFactory.getLogger(DltReplayer.class);
    private static final String DLT = "order.events-dlt";
    private static final String MALFORMED = MalformedEventException.class.getName();

    private final ConsumerFactory<String, String> consumers;
    private final KafkaTemplate<String, String> kafka;

    DltReplayer(ConsumerFactory<String, String> consumers, KafkaTemplate<String, String> kafka) {
        this.consumers = consumers;
        this.kafka = kafka;
    }

    // Yalnızca BAŞLADIĞI ANA KADAR DLT'de birikenleri işler. Yeniden işlenirken tekrar DLT'ye düşen
    // mesajlar bu turda alınmaz: sağlayıcı hâlâ kapalıysa sonsuz döngü olmaz, bir sonraki turu bekler.
    synchronized int replay() {
        try (Consumer<String, String> consumer = consumers.createConsumer("notification-dlt-replay", "replay")) {
            List<TopicPartition> partitions = consumer.partitionsFor(DLT).stream()
                    .map(info -> new TopicPartition(DLT, info.partition())).toList();
            consumer.assign(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);   // bu turun sınırı

            Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.copyOf(partitions));
            for (TopicPartition partition : partitions) {
                OffsetAndMetadata done = committed.get(partition);
                if (done == null) {
                    consumer.seekToBeginning(List.of(partition));
                } else {
                    consumer.seek(partition, done.offset());
                }
            }

            int replayed = 0;
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                    if (record.offset() >= end.get(partition)) {
                        continue;   // tur başladıktan sonra düştü: sıradaki tura kalsın
                    }
                    if (MALFORMED.equals(header(record, "kafka_dlt-exception-cause-fqcn"))) {
                        // Bozuk mesaj yeniden işlenince düzelmez: DLT'de kalır, bir insan bakar
                        log.warn("malformed {} at {} stays in DLT", record.key(), partition);
                        continue;
                    }
                    ProducerRecord<String, String> again = new ProducerRecord<>("order.events", record.key(), record.value());
                    again.headers().add("type", record.headers().lastHeader("type").value());
                    kafka.send(again).join();
                    replayed++;
                }
            }

            // Bu turun sınırına kadar işlendi diye kaydet: aynı mesajlar bir daha geri yazılmaz
            Map<TopicPartition, OffsetAndMetadata> upTo = new HashMap<>();
            end.forEach((partition, offset) -> upTo.put(partition, new OffsetAndMetadata(offset)));
            consumer.commitSync(upTo);

            log.info("replayed {} message(s) from {}", replayed, DLT);
            return replayed;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}