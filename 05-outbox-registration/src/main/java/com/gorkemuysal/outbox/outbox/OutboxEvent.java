package com.gorkemuysal.outbox.outbox;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "outbox_events",
        indexes = @Index(name = "outbox_pending_idx", columnList = "id",
                options = "where published_at is null"))   // sadece bekleyen satırların index'i
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String aggregateId;     // hangi kullanıcı → Kafka key

    @Column(nullable = false)
    private String type;            // "UserRegistered"

    @Column(nullable = false, columnDefinition = "text")
    private String payload;         // Kafka value

    @Column(nullable = false)
    private Instant createdAt;

    private Instant publishedAt;    // null = henüz yayınlanmadı

    protected OutboxEvent() {
    }

    public OutboxEvent(String aggregateId, String type, String payload) {
        this.aggregateId = aggregateId;
        this.type = type;
        this.payload = payload;
        this.createdAt = Instant.now();
    }

    public void markPublished() {
        this.publishedAt = Instant.now();
    }

    public Long getId() { return id; }
    public String getAggregateId() { return aggregateId; }
    public String getType() { return type; }
    public String getPayload() { return payload; }
    public Instant getPublishedAt() { return publishedAt; }
}
