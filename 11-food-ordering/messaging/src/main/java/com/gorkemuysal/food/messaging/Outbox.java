package com.gorkemuysal.food.messaging;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

// Servislerin kullandığı tek kapı: "bu mesajı, şu anki işlemle birlikte gönderilmek üzere kaydet"
@Component
public class Outbox {

    private final OutboxEventRepository events;
    private final JsonMapper json;

    Outbox(OutboxEventRepository events, JsonMapper json) {
        this.events = events;
        this.json = json;
    }

    // MANDATORY: çağıran bir işlemin içinde olmak zorunda. İşlem yoksa hata fırlatır,
    // böylece "iş ile mesaj aynı işlemde" kuralı yanlışlıkla bozulamaz.
    @Transactional(propagation = Propagation.MANDATORY)
    public void add(String topic, UUID aggregateId, Object message) {
        String type = message.getClass().getSimpleName();
        events.save(new OutboxEvent(topic, aggregateId, type, json.writeValueAsString(message)));
    }
}