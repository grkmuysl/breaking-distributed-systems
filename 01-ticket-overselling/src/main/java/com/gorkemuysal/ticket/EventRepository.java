package com.gorkemuysal.ticket;

import jakarta.persistence.LockModeType;
import jakarta.persistence.QueryHint;
import org.springframework.data.jpa.repository.*;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

public interface EventRepository extends JpaRepository<Event , Long> {

    @Modifying
    @Query("update Event e set e.remaining = e.remaining - 1 where e.id = :id and e.remaining > 0")
    int decrementIfAvailable(@Param("id") Long id);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select e from Event e where e.id = :id")
    @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "3000"))
    Optional<Event> findByIdForUpdate(@Param("id") Long id);

    @Modifying
    @Query("update Event e set e.remaining = :remaining where e.id = :id")
    int updateRemaining(@Param("id") Long id, @Param("remaining") int remaining);
}
