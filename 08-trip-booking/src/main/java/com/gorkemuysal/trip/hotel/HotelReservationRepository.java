package com.gorkemuysal.trip.hotel;

import org.springframework.data.jpa.repository.JpaRepository;

public interface HotelReservationRepository extends JpaRepository<HotelReservation, String> {
}