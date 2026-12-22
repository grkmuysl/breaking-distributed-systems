package com.gorkemuysal.trip.car;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "car_reservations")
public class CarReservation {

    @Id
    private String tripId;

    protected CarReservation() {
    }

    public CarReservation(String tripId) {
        this.tripId = tripId;
    }
}