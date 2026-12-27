package com.gorkemuysal.food.courier;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

// Bir siparişin teslimat kaydı: "bu siparişe kurye bulunacak / bulundu"
@Entity
@Table(name = "deliveries")
public class Delivery {

    @Id
    private UUID id;

    @Column(unique = true)   // bir sipariş için tek teslimat kaydı (D3'ün veritabanı güvencesi)
    private UUID orderId;

    private UUID courierId;  // ASSIGNED ise atanan kurye

    @Enumerated(EnumType.STRING)
    private DeliveryStatus status;

    private Instant createdAt;

    protected Delivery() {
    }

    public Delivery(UUID orderId) {
        this.id = UUID.randomUUID();
        this.orderId = orderId;
        this.status = DeliveryStatus.SEARCHING;
        this.createdAt = Instant.now();
    }

    public UUID getId() { return id; }
    public UUID getOrderId() { return orderId; }
    public UUID getCourierId() { return courierId; }
    public DeliveryStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
}