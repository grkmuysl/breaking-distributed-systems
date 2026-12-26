package com.gorkemuysal.food.restaurant;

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
class RestaurantCommandListener {

    private static final Logger log = LoggerFactory.getLogger(RestaurantCommandListener.class);

    private final TicketRepository tickets;
    private final Inbox inbox;
    private final JsonMapper json;

    RestaurantCommandListener(TicketRepository tickets, Inbox inbox, JsonMapper json) {
        this.tickets = tickets;
        this.inbox = inbox;
        this.json = json;
    }

    // Inbox kaydı ve fiş aynı işlemde yazılır: ya ikisi birden kalıcı olur ya hiçbiri.
    @KafkaListener(topics = "restaurant.commands", groupId = "restaurant-service")
    @Transactional
    void on(ConsumerRecord<String, String> record) {
        String type = new String(record.headers().lastHeader("type").value(), StandardCharsets.UTF_8);
        if (!inbox.firstTime(type + ":" + record.key())) {
            log.info("duplicate {}:{} ignored", type, record.key());
            return;
        }

        switch (type) {
            case "RequestRestaurantApproval" -> {
                RequestRestaurantApproval command = json.readValue(record.value(), RequestRestaurantApproval.class);
                tickets.save(new Ticket(command.orderId(), command.restaurantId(), command.totalKurus()));
                log.info("ticket opened for order {} at {}", command.orderId(), command.restaurantId());
            }
            case "CancelTicket" -> {
                CancelTicket command = json.readValue(record.value(), CancelTicket.class);
                // Order süreci yönetiyor; iptal kararı kesin. Fiş kabul edilmiş olsa bile iptal edilir.
                if (tickets.cancel(command.orderId()) == 1) {
                    log.info("ticket for order {} cancelled by order service", command.orderId());
                } else {
                    log.info("ticket for order {} not cancellable (missing or rejected)", command.orderId());
                }
            }
            default -> log.warn("unknown command type {} for {}, skipped", type, record.key());
        }
    }
}