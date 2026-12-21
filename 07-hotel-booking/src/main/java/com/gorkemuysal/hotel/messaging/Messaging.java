package com.gorkemuysal.hotel.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

// Outbox (gönderme) ve inbox (alma) tek yerde.
// MANDATORY: açık bir transaction yoksa hata fırlatır; iş verisiyle ayrı commit edilmesini engeller.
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

    public void publish(String service, SagaEvent event) {
        outbox.save(new OutboxEvent(event.bookingId(), json.writeValueAsString(event)));
        log.info("[{}] booking={} → {}", service, event.bookingId(), event.type());
    }

    // true = bu servis bu olayı ilk kez görüyor
    public boolean firstTime(String service, SagaEvent event) {
        boolean first = inbox.insertIfAbsent(service + ":" + event.eventId()) == 1;
        if (!first) {
            log.info("[{}] booking={} duplicate {} skipped", service, event.bookingId(), event.type());
        }
        return first;
    }

    @Transactional(propagation = Propagation.SUPPORTS)   // sadece JSON çözer, transaction gerekmez
    public SagaEvent parse(String payload) {
        return json.readValue(payload, SagaEvent.class);
    }
}