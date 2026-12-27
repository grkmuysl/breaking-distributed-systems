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
class RestaurantEventListener {

    private static final Logger log = LoggerFactory.getLogger(RestaurantEventListener.class);

    private final OrderService orderService;
    private final Inbox inbox;
    private final JsonMapper json;

    RestaurantEventListener(OrderService orderService, Inbox inbox, JsonMapper json) {
        this.orderService = orderService;
        this.inbox = inbox;
        this.json = json;
    }

    // Inbox kaydı, sipariş durumu ve giden komut aynı işlemde: ya hepsi kalıcı olur ya hiçbiri.
    @KafkaListener(topics = "restaurant.events", groupId = "order-service")
    @Transactional
    void on(ConsumerRecord<String, String> record) {
        String type = new String(record.headers().lastHeader("type").value(), StandardCharsets.UTF_8);
        if (!inbox.firstTime(type + ":" + record.key())) {
            log.info("duplicate {}:{} ignored", type, record.key());
            return;
        }

        switch (type) {
            case "RestaurantRejected" -> orderService.onRestaurantRejected(
                    json.readValue(record.value(), RestaurantRejected.class).orderId());
            case "RestaurantAccepted" -> orderService.onRestaurantAccepted(
                    json.readValue(record.value(), RestaurantAccepted.class).orderId());
            default -> log.warn("unknown event type {} for {}, skipped", type, record.key());
        }
    }
}