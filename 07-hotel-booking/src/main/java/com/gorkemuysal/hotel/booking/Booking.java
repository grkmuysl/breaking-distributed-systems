package com.gorkemuysal.hotel.booking;

import jakarta.persistence.*;

@Entity
@Table(name = "bookings")
public class Booking {

    @Id
    private String id;

    @Column(nullable = false)
    private String userId;

    @Column(nullable = false)
    private String roomType;

    private int amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private BookingStatus status;

    protected Booking() {
    }

    public Booking(String id, String userId, String roomType, int amount) {
        this.id = id;
        this.userId = userId;
        this.roomType = roomType;
        this.amount = amount;
        this.status = BookingStatus.PENDING;
    }

    public void confirm() { this.status = BookingStatus.CONFIRMED; }

    public void reject() { this.status = BookingStatus.REJECTED; }

    public String getId() { return id; }
    public String getUserId() { return userId; }
    public String getRoomType() { return roomType; }
    public int getAmount() { return amount; }
    public BookingStatus getStatus() { return status; }
}