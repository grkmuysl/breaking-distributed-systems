package com.gorkemuysal.trip.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Component
@Transactional(propagation = Propagation.MANDATORY)
public class Messaging {

    private static final Logger log = LoggerFactory.getLogger(Messaging.class);

    private final OutboxEventRepository outbox;
    private final ProcessedMessageRepository inbox;
    private final JsonMapper json;

    public Messaging(OutboxEventRepository outbox, ProcessedMessageRepository inbox, JsonMapper json) {
        this.outbox = outbox;
        this.inbox = inbox;
        this.json = json;
    }

    // 1. Orkestratör → servis: "uçuş ayır"
    public void send(Command command) {
        outbox.save(new OutboxEvent(KafkaTopics.TRIP_COMMANDS, command.tripId(), json.writeValueAsString(command)));
        log.info("[orchestrator] → {} {}", command.action(), command.step());
    }

    // 2. Servis → orkestratör: "ayırdım"
    public void send(Reply reply) {
        outbox.save(new OutboxEvent(KafkaTopics.TRIP_REPLIES, reply.tripId(), json.writeValueAsString(reply)));
        log.info("[{}] → {} {}", reply.step(), reply.action(), reply.success() ? "OK" : "FAILED");
    }

    // true = bu servis bu mesajı ilk kez görüyor
    public boolean firstTime(String service, String messageId) {
        return inbox.insertIfAbsent(service + ":" + messageId) == 1;
    }

    @Transactional(propagation = Propagation.SUPPORTS)
    public <T> T parse(String payload, Class<T> type) {
        return json.readValue(payload, type);
    }
}