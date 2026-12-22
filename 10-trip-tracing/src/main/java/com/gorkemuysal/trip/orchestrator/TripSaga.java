package com.gorkemuysal.trip.orchestrator;

import jakarta.persistence.*;

import java.time.Instant;

// Bir seyahatin saga'sı: "şu an hangi adımdayız?" sorusunun tek cevap yeri
@Entity
@Table(name = "trip_sagas")
public class TripSaga {

    @Id
    private String id;

    @Column(nullable = false)
    private String userId;

    @Column(nullable = false)
    private Instant createdAt;     // saga ne zaman başladı? (süre metriği için)

    @Column(nullable = false)
    private Instant updatedAt;     // son adım ne zaman atıldı?

    @Version
    private Long version;          // cevap ve timeout aynı anda gelirse biri kaybetsin (P1)

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaStatus status;

    protected TripSaga() {
    }

    public TripSaga(String id, String userId) {
        this.id = id;
        this.userId = userId;
        this.status = SagaStatus.STARTED;
        this.createdAt = Instant.now();
        this.updatedAt = this.createdAt;
    }

    // Durumu değiştirmenin tek yolu
    public void moveTo(SagaStatus target) {
        if (!status.canMoveTo(target)) {
            throw new IllegalStateException("Saga " + id + ": " + status + " → " + target + " is not allowed");
        }
        this.status = target;
        this.updatedAt = Instant.now();
    }

    public String getId() { return id; }
    public String getUserId() { return userId; }
    public SagaStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
}