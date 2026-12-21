package com.gorkemuysal.trip.payment;

import org.springframework.data.jpa.repository.JpaRepository;

public interface PaymentReservationRepository extends JpaRepository<PaymentReservation, String> {
}