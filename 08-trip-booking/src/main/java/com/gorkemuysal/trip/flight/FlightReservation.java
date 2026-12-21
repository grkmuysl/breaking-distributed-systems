package com.gorkemuysal.trip.flight;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "flight_reservations")
public class FlightReservation {

    @Id
    private String tripId;

    protected FlightReservation() {
    }

    public FlightReservation(String tripId) {
        this.tripId = tripId;
    }
}