package com.gorkemuysal.food.restaurant;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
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

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "ticket_lines", joinColumns = @JoinColumn(name = "ticket_id"))
    @OrderColumn(name = "line_no")
    private List<TicketLine> lines = new ArrayList<>();

    @Enumerated(EnumType.STRING)
    private TicketStatus status;

    private Instant createdAt;

    protected Ticket() {
    }

    public Ticket(UUID orderId, String restaurantId, List<TicketLine> lines) {
        this.id = UUID.randomUUID();
        this.orderId = orderId;
        this.restaurantId = restaurantId;
        this.lines = new ArrayList<>(lines);
        this.totalKurus = lines.stream().mapToLong(TicketLine::lineTotalKurus).sum();
        this.status = TicketStatus.WAITING;
        this.createdAt = Instant.now();
    }

    public UUID getId() { return id; }
    public UUID getOrderId() { return orderId; }
    public String getRestaurantId() { return restaurantId; }
    public long getTotalKurus() { return totalKurus; }
    public List<TicketLine> getLines() { return List.copyOf(lines); }
    public TicketStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
}