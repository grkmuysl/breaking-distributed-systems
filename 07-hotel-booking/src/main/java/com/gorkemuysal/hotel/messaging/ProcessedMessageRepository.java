package com.gorkemuysal.hotel.messaging;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface ProcessedMessageRepository extends JpaRepository<ProcessedMessage, String> {

    @Modifying
    @Query(value = """
            INSERT INTO processed_messages (id, processed_at) VALUES (:id, now())
            ON CONFLICT (id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(String id);
}