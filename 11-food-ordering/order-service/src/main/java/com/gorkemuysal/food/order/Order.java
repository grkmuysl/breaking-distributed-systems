package com.gorkemuysal.food.order;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "orders")   // "order" SQL'de ayrılmış kelime
public class Order {

    @Id
    private UUID id;

    private String customerId;
    private String restaurantId;

    // Para kuruş olarak tam sayı: 250,50 TL = 25050. Kayan noktada yuvarlama hatası olmaz.
    private long totalKurus;

    @Enumerated(EnumType.STRING)
    private OrderStatus status;

    private Instant createdAt;

    // Şu anki bekleme durumunun son tarihi (ör. restoran en geç ne zamana kadar cevap vermeli). Yoksa null.
    private Instant deadline;

    protected Order() {
    }

    public Order(String customerId, String restaurantId, long totalKurus) {
        this.id = UUID.randomUUID();
        this.customerId = customerId;
        this.restaurantId = restaurantId;
        this.totalKurus = totalKurus;
        this.status = OrderStatus.PAYMENT_PENDING;
        this.createdAt = Instant.now();
    }


    public UUID getId() { return id; }
    public String getCustomerId() { return customerId; }
    public String getRestaurantId() { return restaurantId; }
    public long getTotalKurus() { return totalKurus; }
    public OrderStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getDeadline() { return deadline; }
}