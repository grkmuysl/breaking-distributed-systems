package com.gorkemuysal.trip.messaging;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "outbox_events",
        indexes = @Index(name = "outbox_pending_idx", columnList = "id",
                options = "where published_at is null"))
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String topic;

    @Column(nullable = false)
    private String aggregateId;     // tripId → Kafka key

    @Column(nullable = false, columnDefinition = "text")
    private String payload;         // SagaEvent JSON

    @Column(nullable = false)
    private Instant createdAt;

    private Instant publishedAt;

    private String traceparent;     // olayı yazan isteğin trace kimliği (W3C formatı)

    protected OutboxEvent() {
    }

    public OutboxEvent(String topic, String aggregateId, String payload, String traceparent) {
        this.topic = topic;
        this.aggregateId = aggregateId;
        this.payload = payload;
        this.traceparent = traceparent;
        this.createdAt = Instant.now();
    }

    public void markPublished() { this.publishedAt = Instant.now(); }

    public String getTopic() { return topic; }
    public String getAggregateId() { return aggregateId; }
    public String getPayload() { return payload; }
    public String getTraceparent() { return traceparent; }
}