package com.gorkemuysal.kafka;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

public class OrderConsumer {

    static final String TOPIC = "orders-v3";

    static final int CONSUMER_COUNT = 3;
    static final String GROUP_ID = "order-processor-v3-" + CONSUMER_COUNT;
    static final List<String> EVENTS = List.of("OrderCreated", "OrderPaid", "OrderShipped");

    // Bütün thread'lerin ortak gördüğü durum
    static final Map<String, String> lastEvent = new ConcurrentHashMap<>();
    static final AtomicInteger received = new AtomicInteger();
    static final AtomicInteger outOfOrder = new AtomicInteger();

    // Düzgün kapanış için: shutdown hook bunlara ulaşabilmeli
    static final List<KafkaConsumer<String, String>> consumers = new CopyOnWriteArrayList<>();
    static final List<Thread> threads = new ArrayList<>();

    public static void main(String[] args) {
        for (int i = 0; i < CONSUMER_COUNT; i++) {
            Thread t = new Thread(OrderConsumer::runConsumer, ProcessHandle.current().pid() + "/consumer-" + i);
            threads.add(t);
            t.start();
        }

        // JVM kapanırken (Stop butonu, kill) çalışır
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("SHUTDOWN: waking up consumers...");
            consumers.forEach(KafkaConsumer::wakeup);   // poll()'u kes; wakeup() thread-safe tek metot
            for (Thread t : threads) {
                try {
                    t.join(5000);                        // close() bitene kadar bekle
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }));
    }

    static void runConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        String name = Thread.currentThread().getName();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumers.add(consumer);
            consumer.subscribe(List.of(TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    System.out.printf("REVOKED  %s <- %s%n", name, partitions);   // elimden alındı
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    System.out.printf("ASSIGNED %s <- %s%n", name, partitions);   // bana verildi
                }
            });

            int mine = 0;
            try {
                while (true) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> record : records) {
                        String[] parts = record.value().split(",");
                        String orderId = parts[0];
                        String event = parts[1];

                        String previous = lastEvent.get(orderId);
                        String expected = previous == null
                                ? EVENTS.get(0)
                                : EVENTS.get(Math.min(EVENTS.indexOf(previous) + 1, EVENTS.size() - 1));

                        if (!event.equals(expected)) {
                            outOfOrder.incrementAndGet();
                            System.out.printf("OUT OF ORDER: %s got %s after %s (%s, partition=%d)%n",
                                    orderId, event, previous, name, record.partition());
                        }
                        lastEvent.put(orderId, event);
                        received.incrementAndGet();

                        sleep(2); // gerçek işi taklit et (DB'ye yazma vb.)
                        mine++;
                    }

                    // Sadece mesaj geldiğinde yaz (boş poll'lar her 500 ms'de bir döner)
                    if (!records.isEmpty()) {
                        System.out.printf("--- %s processed=%d total=%d outOfOrder=%d%n",
                                name, mine, received.get(), outOfOrder.get());
                    }
                }
            } catch (WakeupException e) {
                System.out.println("LEAVING GROUP " + name);
            }
        }   // try-with-resources → consumer.close() → Kafka'ya LeaveGroup gider
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
