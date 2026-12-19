package com.gorkemuysal.outbox.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    List<OutboxEvent> findTop100ByPublishedAtIsNullOrderByIdAsc();

    @Query(value = """
        SELECT * FROM outbox_events
        WHERE published_at IS NULL
        ORDER BY id
        LIMIT :batchSize
        FOR UPDATE SKIP LOCKED
        """, nativeQuery = true)
    List<OutboxEvent> lockNextBatch(int batchSize);

    // Her çağrı kendi kısa transaction'ında en fazla batchSize satır siler
    @Modifying
    @Transactional
    @Query(value = """
        DELETE FROM outbox_events
        WHERE id IN (SELECT id FROM outbox_events
                     WHERE published_at < :cutoff
                     ORDER BY id
                     LIMIT :batchSize)
        """, nativeQuery = true)
    int deletePublishedBefore(Instant cutoff, int batchSize);
}
