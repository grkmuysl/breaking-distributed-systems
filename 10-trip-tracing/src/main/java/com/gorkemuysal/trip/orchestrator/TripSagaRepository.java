package com.gorkemuysal.trip.orchestrator;

import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;

public interface TripSagaRepository extends JpaRepository<TripSaga, String> {

    List<TripSaga> findByStatusInAndUpdatedAtBefore(Collection<SagaStatus> statuses, Instant deadline);
}