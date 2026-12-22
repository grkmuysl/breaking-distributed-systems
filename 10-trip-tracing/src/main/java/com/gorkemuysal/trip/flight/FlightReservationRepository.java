package com.gorkemuysal.trip.flight;

import org.springframework.data.jpa.repository.JpaRepository;

public interface FlightReservationRepository extends JpaRepository<FlightReservation, String> {
}