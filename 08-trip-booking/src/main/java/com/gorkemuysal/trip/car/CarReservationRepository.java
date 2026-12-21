package com.gorkemuysal.trip.car;

import org.springframework.data.jpa.repository.JpaRepository;

public interface CarReservationRepository extends JpaRepository<CarReservation, String> {
}