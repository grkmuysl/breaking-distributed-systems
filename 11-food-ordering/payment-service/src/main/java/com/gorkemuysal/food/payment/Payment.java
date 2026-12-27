package com.gorkemuysal.food.payment;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payments")
public class Payment {

    @Id
    private UUID id;

    private UUID orderId;
    private String customerId;      // tekrar sorarken bankaya aynı bilgileri gönderebilmek için
    private long amountKurus;

    @Enumerated(EnumType.STRING)
    private PaymentStatus status;

    private int attempts;           // PENDING iken bankaya kaç kez yeniden soruldu
    private Instant nextAttemptAt;  // PENDING ise bir sonraki deneme ne zaman

    private boolean refundRequested; // tahsilat sürerken iade istendi: tahsilat bitince iade başlatılacak

    private Instant createdAt;

    protected Payment() {
    }

    public Payment(UUID orderId, String customerId, long amountKurus, PaymentStatus status, Instant nextAttemptAt) {
        this.id = UUID.randomUUID();
        this.orderId = orderId;
        this.customerId = customerId;
        this.amountKurus = amountKurus;
        this.status = status;
        this.nextAttemptAt = nextAttemptAt;
        this.createdAt = Instant.now();
    }

    public UUID getId() { return id; }
    public UUID getOrderId() { return orderId; }
    public String getCustomerId() { return customerId; }
    public long getAmountKurus() { return amountKurus; }
    public PaymentStatus getStatus() { return status; }
    public int getAttempts() { return attempts; }
    public Instant getNextAttemptAt() { return nextAttemptAt; }
    public Instant getCreatedAt() { return createdAt; }
    public boolean isRefundRequested() { return refundRequested; }
}