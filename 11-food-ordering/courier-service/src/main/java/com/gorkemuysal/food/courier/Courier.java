package com.gorkemuysal.food.courier;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "couriers")
public class Courier {

    @Id
    private UUID id;

    private String name;

    @Enumerated(EnumType.STRING)
    private CourierStatus status;

    private UUID currentOrderId;     // BUSY ise taşıdığı sipariş
    private Instant availableSince;  // en uzun süredir bekleyen kurye önce iş alsın diye

    protected Courier() {
    }

    public Courier(String name) {
        this.id = UUID.randomUUID();
        this.name = name;
        this.status = CourierStatus.AVAILABLE;
        this.availableSince = Instant.now();
    }

    public UUID getId() { return id; }
    public String getName() { return name; }
    public CourierStatus getStatus() { return status; }
    public UUID getCurrentOrderId() { return currentOrderId; }
    public Instant getAvailableSince() { return availableSince; }
}