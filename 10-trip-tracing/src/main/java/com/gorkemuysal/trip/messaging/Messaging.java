package com.gorkemuysal.trip.messaging;

import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.util.HashMap;
import java.util.Map;

@Component
@Transactional(propagation = Propagation.MANDATORY)
public class Messaging {

    private static final Logger log = LoggerFactory.getLogger(Messaging.class);

    private final OutboxEventRepository outbox;
    private final ProcessedMessageRepository inbox;
    private final JsonMapper json;
    private final Tracer tracer;
    private final Propagator propagator;

    public Messaging(OutboxEventRepository outbox, ProcessedMessageRepository inbox, JsonMapper json,
                     Tracer tracer, Propagator propagator) {
        this.outbox = outbox;
        this.inbox = inbox;
        this.json = json;
        this.tracer = tracer;
        this.propagator = propagator;
    }

    public void send(Command command) {
        outbox.save(new OutboxEvent(KafkaTopics.TRIP_COMMANDS, command.tripId(), json.writeValueAsString(command), currentTraceparent()));
        log.info("[orchestrator] → {} {}", command.action(), command.step());
    }

    public void send(Reply reply) {
        outbox.save(new OutboxEvent(KafkaTopics.TRIP_REPLIES, reply.tripId(), json.writeValueAsString(reply), currentTraceparent()));
        log.info("[{}] → {} {}", reply.step(), reply.action(), reply.success() ? "OK" : "FAILED");
    }

    // Şu anki trace'i "00-<traceId>-<spanId>-01" metnine çevir
    private String currentTraceparent() {
        if (tracer.currentSpan() == null) return null;
        Map<String, String> carrier = new HashMap<>();
        propagator.inject(tracer.currentTraceContext().context(), carrier, Map::put);
        return carrier.get("traceparent");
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