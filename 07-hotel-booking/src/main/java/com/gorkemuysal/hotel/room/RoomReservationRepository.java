package com.gorkemuysal.hotel.room;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.util.List;

public interface RoomReservationRepository extends JpaRepository<RoomReservation, String> {

    // 1 = blokeyi şimdi kaldırdık, 0 = zaten kaldırılmış (ya da hiç yoktu)
    @Modifying
    @Query(value = """
            UPDATE room_reservations SET status = 'RELEASED'
            WHERE booking_id = :bookingId AND status = 'HELD'
            """, nativeQuery = true)
    int markReleased(String bookingId);

    @Modifying
    @Query(value = """
            UPDATE room_reservations SET status = 'CONFIRMED'
            WHERE booking_id = :bookingId AND status = 'HELD'
            """, nativeQuery = true)
    int markConfirmed(String bookingId);

    boolean existsByRoomTypeAndStatus(String roomType, ReservationStatus status);

    List<RoomReservation> findByRoomTypeAndStatusOrderByCreatedAt(String roomType, ReservationStatus status);
}