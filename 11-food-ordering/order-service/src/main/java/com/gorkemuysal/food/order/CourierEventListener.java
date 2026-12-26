package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.Inbox;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

@Component
class CourierEventListener {

    private static final Logger log = LoggerFactory.getLogger(CourierEventListener.class);

    private final OrderService orderService;
    private final Inbox inbox;
    private final JsonMapper json;

    CourierEventListener(OrderService orderService, Inbox inbox, JsonMapper json) {
        this.orderService = orderService;
        this.inbox = inbox;
        this.json = json;
    }

    @KafkaListener(topics = "courier.events", groupId = "order-service")
    @Transactional
    void on(ConsumerRecord<String, String> record) {
        String type = new String(record.headers().lastHeader("type").value(), StandardCharsets.UTF_8);
        if (!inbox.firstTime(type + ":" + record.key())) {
            log.info("duplicate {}:{} ignored", type, record.key());
            return;
        }

        switch (type) {
            case "CourierAssigned" -> orderService.onCourierAssigned(
                    json.readValue(record.value(), CourierAssigned.class).orderId());
            case "DeliveryCompleted" -> orderService.onDelivered(
                    json.readValue(record.value(), DeliveryCompleted.class).orderId());
            default -> log.warn("unknown event type {} for {}, skipped", type, record.key());
        }
    }
}