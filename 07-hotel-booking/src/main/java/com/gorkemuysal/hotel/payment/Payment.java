package com.gorkemuysal.hotel.payment;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "payments")
public class Payment {

    @Id
    private String bookingId;      // bir rezervasyon için en fazla bir ödeme

    @Column(nullable = false)
    private String userId;

    private int amount;

    protected Payment() {
    }

    public Payment(String bookingId, String userId, int amount) {
        this.bookingId = bookingId;
        this.userId = userId;
        this.amount = amount;
    }

    public int getAmount() { return amount; }
}