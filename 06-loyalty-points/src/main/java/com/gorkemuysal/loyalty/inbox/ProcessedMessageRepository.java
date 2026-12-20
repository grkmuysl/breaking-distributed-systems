package com.gorkemuysal.loyalty.inbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface ProcessedMessageRepository extends JpaRepository<ProcessedMessage, String> {

    // 1 = ilk kez görüldü, 0 = daha önce işlenmiş (PK çakıştı, hiçbir şey yapılmadı)
    @Modifying
    @Query(value = """
            INSERT INTO processed_messages (message_id, processed_at) VALUES (:messageId, now())
            ON CONFLICT (message_id) DO NOTHING
            """, nativeQuery = true)
    int markProcessed(String messageId);
}