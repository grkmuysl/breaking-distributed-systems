package com.gorkemuysal.trip.orchestrator;

import com.gorkemuysal.trip.messaging.Command;
import com.gorkemuysal.trip.messaging.Messaging;
import com.gorkemuysal.trip.messaging.Step;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;

// Çok uzun süredir cevap bekleyen saga'ları bulur ve geri çevirir
@Component
public class SagaTimeoutJob {

    private static final Logger log = LoggerFactory.getLogger(SagaTimeoutJob.class);

    // Hangi durumda kimin cevabını bekliyoruz?
    private static final Map<SagaStatus, Step> WAITING_FOR = Map.of(
            SagaStatus.STARTED, Step.FLIGHT,
            SagaStatus.FLIGHT_RESERVED, Step.HOTEL,
            SagaStatus.HOTEL_RESERVED, Step.CAR,
            SagaStatus.CAR_RESERVED, Step.PAYMENT);

    private final TripSagaRepository sagas;
    private final Messaging messaging;
    private final long timeoutMs;
    private final SagaMetrics metrics;

    public SagaTimeoutJob(TripSagaRepository sagas, Messaging messaging,
                          @Value("${saga.timeout-ms:30000}") long timeoutMs, SagaMetrics metrics) {
        this.sagas = sagas;
        this.messaging = messaging;
        this.timeoutMs = timeoutMs;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void cancelTimedOutSagas() {
        Instant deadline = Instant.now().minusMillis(timeoutMs);
        for (TripSaga saga : sagas.findByStatusInAndUpdatedAtBefore(WAITING_FOR.keySet(), deadline)) {
            try (var ignored = MDC.putCloseable("sagaId", saga.getId())) {
                Step silent = WAITING_FOR.get(saga.getStatus());
                log.warn("[orchestrator] {} did not answer in {} ms", silent, timeoutMs);
                saga.moveTo(SagaStatus.COMPENSATING);
                metrics.timedOut(silent);
                messaging.send(Command.cancel(saga.getId(), silent));   // yapmış olabilir: onu da iptal et
            }
        }
    }
}