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
    private String aggregateId;     // bookingId → Kafka key

    @Column(nullable = false, columnDefinition = "text")
    private String payload;         // SagaEvent JSON

    @Column(nullable = false)
    private Instant createdAt;

    private Instant publishedAt;

    @Column(nullable = false)
    private String topic;

    protected OutboxEvent() {
    }

    public OutboxEvent(String topic, String aggregateId, String payload) {
        this.topic = topic;
        this.aggregateId = aggregateId;
        this.payload = payload;
        this.createdAt = Instant.now();
    }

    public String getTopic() { return topic; }

    public void markPublished() { this.publishedAt = Instant.now(); }

    public String getAggregateId() { return aggregateId; }
    public String getPayload() { return payload; }
}