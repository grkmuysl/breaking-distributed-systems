package com.gorkemuysal.food.messaging;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "outbox")
public class OutboxEvent {

    @Id
    private UUID id;

    private String topic;        // hangi Kafka topic'ine gidecek
    private UUID aggregateId;    // hangi siparişle ilgili; Kafka mesaj anahtarı da bu olacak
    private String type;         // mesajın türü: AuthorizePayment, ...

    @Column(columnDefinition = "text")
    private String payload;      // mesajın JSON gövdesi

    private Instant createdAt;
    private Instant publishedAt; // null = henüz Kafka'ya gönderilmedi

    protected OutboxEvent() {
    }

    public OutboxEvent(String topic, UUID aggregateId, String type, String payload) {
        this.id = UUID.randomUUID();
        this.topic = topic;
        this.aggregateId = aggregateId;
        this.type = type;
        this.payload = payload;
        this.createdAt = Instant.now();
    }

    public void markPublished() {
        this.publishedAt = Instant.now();
    }

    public UUID getId() { return id; }
    public String getTopic() { return topic; }
    public UUID getAggregateId() { return aggregateId; }
    public String getType() { return type; }
    public String getPayload() { return payload; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getPublishedAt() { return publishedAt; }
}