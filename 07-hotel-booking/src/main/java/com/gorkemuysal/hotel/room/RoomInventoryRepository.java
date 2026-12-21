package com.gorkemuysal.hotel.room;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface RoomInventoryRepository extends JpaRepository<RoomInventory, String> {

    // P1'deki atomik UPDATE: 1 = oda bloke edildi, 0 = boş oda yok
    @Modifying
    @Query(value = """
            UPDATE room_inventory SET available = available - 1
            WHERE room_type = :roomType AND available > 0
            """, nativeQuery = true)
    int reserveOne(String roomType);

    // Telafi: bloke edilen odayı geri ver
    @Modifying
    @Query(value = "UPDATE room_inventory SET available = available + 1 WHERE room_type = :roomType", nativeQuery = true)
    int releaseOne(String roomType);

    // Aynı oda tipi için gelen olayları sıraya sokar
    @Query(value = "SELECT available FROM room_inventory WHERE room_type = :roomType FOR UPDATE", nativeQuery = true)
    Integer lock(String roomType);
}