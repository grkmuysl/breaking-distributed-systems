package com.gorkemuysal.trip.payment;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "payment_reservations")
public class PaymentReservation {

    @Id
    private String tripId;

    protected PaymentReservation() {
    }

    public PaymentReservation(String tripId) {
        this.tripId = tripId;
    }
}