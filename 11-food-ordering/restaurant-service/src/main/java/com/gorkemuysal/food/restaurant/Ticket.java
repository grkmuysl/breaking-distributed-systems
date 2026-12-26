package com.gorkemuysal.food.restaurant;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

// Mutfak fişi: restoranın ekranına düşen "şu sipariş geldi, kabul ediyor musun?" kaydı.
// Restoran servisi siparişin tamamını değil, yalnızca kendi işi için gerekeni tutar.
@Entity
@Table(name = "tickets")
public class Ticket {

    @Id
    private UUID id;

    @Column(unique = true)
    private UUID orderId;
    private String restaurantId;
    private long totalKurus;

    @Enumerated(EnumType.STRING)
    private TicketStatus status;

    private Instant createdAt;

    protected Ticket() {
    }

    public Ticket(UUID orderId, String restaurantId, long totalKurus) {
        this.id = UUID.randomUUID();
        this.orderId = orderId;
        this.restaurantId = restaurantId;
        this.totalKurus = totalKurus;
        this.status = TicketStatus.WAITING;
        this.createdAt = Instant.now();
    }

    public UUID getId() { return id; }
    public UUID getOrderId() { return orderId; }
    public String getRestaurantId() { return restaurantId; }
    public long getTotalKurus() { return totalKurus; }
    public TicketStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
}