package com.gorkemuysal.loyalty.ledger;

import jakarta.persistence.*;

import java.time.Instant;

// Ledger: her sipariş için bir puan kaydı. Bakiye = kayıtların toplamı (P2'deki gibi).
@Entity
@Table(name = "points_ledger",
        uniqueConstraints = @UniqueConstraint(name = "uk_points_ledger_order", columnNames = "order_id"))
public class PointsLedgerEntry {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "order_id", nullable = false)
    private String orderId;          // iş anahtarı: bir sipariş en fazla bir kez puan getirir

    @Column(nullable = false)
    private String userId;

    private int points;

    private Instant createdAt;

    protected PointsLedgerEntry() {
    }

    public String getOrderId() { return orderId; }
    public String getUserId() { return userId; }
    public int getPoints() { return points; }
}