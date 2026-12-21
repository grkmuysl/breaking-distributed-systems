package com.gorkemuysal.trip.hotel;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "hotel_reservations")
public class HotelReservation {

    @Id
    private String tripId;

    protected HotelReservation() {
    }

    public HotelReservation(String tripId) {
        this.tripId = tripId;
    }
}