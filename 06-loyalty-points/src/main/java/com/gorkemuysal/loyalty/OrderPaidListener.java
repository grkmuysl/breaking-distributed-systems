package com.gorkemuysal.loyalty;

import com.gorkemuysal.loyalty.award.PointsAwarder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class OrderPaidListener {

    private static final Logger log = LoggerFactory.getLogger(OrderPaidListener.class);

    private final Map<String, AtomicInteger> deliveries = new ConcurrentHashMap<>();   // deney için: mesaj kaç kez geldi

    private final PointsAwarder awarder;
    private final CrashSimulator crashSimulator;

    // Hangi strateji kullanılacak? loyalty.awarder=naive | inbox
    public OrderPaidListener(Map<String, PointsAwarder> awarders,
                             @Value("${loyalty.awarder:inbox}") String mode,
                             CrashSimulator crashSimulator) {
        this.awarder = awarders.get(mode);
        if (awarder == null) {
            throw new IllegalArgumentException("Unknown loyalty.awarder: " + mode + ", expected one of " + awarders.keySet());
        }
        this.crashSimulator = crashSimulator;
        log.info("Using '{}' points awarder", mode);
    }

    @KafkaListener(topics = KafkaTopics.ORDER_PAID, groupId = "loyalty-service")
    void onOrderPaid(String payload) {
        deliveries.computeIfAbsent(payload, p -> new AtomicInteger()).incrementAndGet();
        OrderPaid event = OrderPaid.parse(payload);
        log.info("Received {}", event);
        awarder.award(event);             // DB transaction burada commit oldu
        crashSimulator.afterDbCommit();   // ← offset henüz commit edilmedi
    }

    public int deliveriesOf(String payload) {
        AtomicInteger count = deliveries.get(payload);
        return count == null ? 0 : count.get();
    }
}