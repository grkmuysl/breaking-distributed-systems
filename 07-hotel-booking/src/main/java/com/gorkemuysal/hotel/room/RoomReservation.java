package com.gorkemuysal.hotel.room;

import com.gorkemuysal.hotel.messaging.EventType;
import com.gorkemuysal.hotel.messaging.SagaEvent;
import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "room_reservations")
public class RoomReservation {

    @Id
    private String bookingId;

    @Column(nullable = false)
    private String roomType;

    // Bekleyen müşterinin saga'sına sonradan devam edebilmek için
    @Column(nullable = false)
    private String userId;
    private int amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ReservationStatus status;

    @Column(nullable = false)
    private Instant createdAt;

    protected RoomReservation() {
    }

    public RoomReservation(SagaEvent event, ReservationStatus status) {
        this.bookingId = event.bookingId();
        this.roomType = event.roomType();
        this.userId = event.userId();
        this.amount = event.amount();
        this.status = status;
        this.createdAt = Instant.now();
    }

    public void hold() { this.status = ReservationStatus.HELD; }

    public SagaEvent toEvent(EventType type) {
        return SagaEvent.first(type, bookingId, userId, roomType, amount);
    }
}