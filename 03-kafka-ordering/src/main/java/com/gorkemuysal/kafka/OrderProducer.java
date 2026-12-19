package com.gorkemuysal.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;

public class OrderProducer {

    static final String TOPIC = "orders-v3";
    static final int ORDER_COUNT = 100;
    static final List<String> EVENTS = List.of("OrderCreated", "OrderPaid", "OrderShipped");

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");                   // Kafka nerede?
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());   // key → byte[]
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()); // value → byte[]


        // try-with-resources: blok bitince producer.close() çağrılır
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= ORDER_COUNT; i++) {
                String orderId = "order-" + i;
                for (String event : EVENTS) {
                    String value = orderId + "," + event;

                    // NAİF: key yok → (topic, value)
                    ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, orderId, value);

                    // send() asenkron: mesajı bellekteki tampona koyar ve hemen döner.
                    // Gerçek gönderim arka planda; sonucu bu callback'te öğreniriz.
                    producer.send(record, (metadata, exception) -> {
                        if (exception != null) {
                            System.err.println("SEND FAILED: " + value + " -> " + exception);
                        } else {
                            System.out.println(value + " -> partition " + metadata.partition());
                        }
                    });
                }
            }
            producer.flush();   // tampondaki her şeyin gerçekten gönderilmesini bekle
            System.out.println("Sent " + ORDER_COUNT * EVENTS.size() + " events to " + TOPIC);
        }
    }
}