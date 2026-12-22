package com.gorkemuysal.checkout;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "payments")
public class Payment {

    @Id
    private String orderId;
    private int amount;
    @Enumerated(EnumType.STRING)
    private PaymentStatus status;
    private Instant updatedAt;

    protected Payment() { }

    public Payment(String orderId, int amount) {
        this.orderId = orderId;
        this.amount = amount;
        this.status = PaymentStatus.PENDING;
        this.updatedAt = Instant.now();
    }

    public void markAs(PaymentStatus status) {
        this.status = status;
        this.updatedAt = Instant.now();
    }

    public String getOrderId() { return orderId; }
    public PaymentStatus getStatus() { return status; }
}