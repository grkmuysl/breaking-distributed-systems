package com.gorkemuysal.ticket;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface EventRepository extends JpaRepository<Event , Long> {
    @Modifying
    @Query("update Event e set e.remaining = e.remaining - 1 where e.id = :id and e.remaining > 0")
    int decrementIfAvailable(@Param("id") Long id);
}
