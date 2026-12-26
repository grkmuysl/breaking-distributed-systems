package com.gorkemuysal.food.courier;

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
class CourierCommandListener {

    private static final Logger log = LoggerFactory.getLogger(CourierCommandListener.class);

    private final DeliveryRepository deliveries;
    private final Dispatcher dispatcher;
    private final Inbox inbox;
    private final JsonMapper json;

    CourierCommandListener(DeliveryRepository deliveries, Dispatcher dispatcher, Inbox inbox, JsonMapper json) {
        this.deliveries = deliveries;
        this.dispatcher = dispatcher;
        this.inbox = inbox;
        this.json = json;
    }

    // Inbox kaydı, teslimat kaydı ve (varsa) atama aynı işlemde
    @KafkaListener(topics = "courier.commands", groupId = "courier-service")
    @Transactional
    void on(ConsumerRecord<String, String> record) {
        String type = new String(record.headers().lastHeader("type").value(), StandardCharsets.UTF_8);
        if (!inbox.firstTime(type + ":" + record.key())) {
            log.info("duplicate {}:{} ignored", type, record.key());
            return;
        }

        switch (type) {
            case "FindCourier" -> {
                FindCourier command = json.readValue(record.value(), FindCourier.class);
                deliveries.save(new Delivery(command.orderId()));   // önce "aranıyor" kaydı
                dispatcher.tryAssign(command.orderId());            // boşta kurye varsa hemen ata
            }
            case "CancelDelivery" -> dispatcher.cancel(
                    json.readValue(record.value(), CancelDelivery.class).orderId());
            default -> log.warn("unknown command type {} for {}, skipped", type, record.key());
        }
    }
}