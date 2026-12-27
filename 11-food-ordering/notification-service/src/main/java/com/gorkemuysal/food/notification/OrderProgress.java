package com.gorkemuysal.food.notification;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

// Bir sipariş için müşteriye bildirdiğimiz en ileri aşama.
// Geride kalmış bir olay (DLT'den geç dönen "kabul edildi" gibi) bununla tanınır.
@Entity
@Table(name = "order_progress")
public class OrderProgress {

    @Id
    private String orderId;

    private int stage;

    private Instant updatedAt;

    protected OrderProgress() {
    }

    public String getOrderId() { return orderId; }
    public int getStage() { return stage; }
    public Instant getUpdatedAt() { return updatedAt; }
}