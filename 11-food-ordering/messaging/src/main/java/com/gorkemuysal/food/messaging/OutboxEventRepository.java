package com.gorkemuysal.food.messaging;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    List<OutboxEvent> findByAggregateId(UUID aggregateId);

    // Gönderilmemiş zarflar, en eskisi önce, en fazla 100 tane
    List<OutboxEvent> findTop100ByPublishedAtIsNullOrderByCreatedAtAsc();
}