package com.gorkemuysal.trip.orchestrator;

import com.gorkemuysal.trip.messaging.Step;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;

// Saga'lar hakkında sayılar: kaç tane bitti, ne kadar sürdü, kaçı geri döndü, kim sustu
@Component
public class SagaMetrics {

    private final MeterRegistry registry;

    public SagaMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    // Saga bitti (COMPLETED ya da FAILED): baştan sona ne kadar sürdü?
    public void finished(TripSaga saga) {
        Timer.builder("saga.duration")
                .description("Saganın başlangıcından bitişine kadar geçen süre")
                .tag("outcome", saga.getStatus().name().toLowerCase(Locale.ROOT))   // completed | failed (ROOT: Türkçede "faıled" olmasın)
                .publishPercentileHistogram()                            // p95 hesaplanabilsin
                .register(registry)
                .record(Duration.between(saga.getCreatedAt(), Instant.now()));
    }

    // Bir servis zamanında cevap vermedi
    public void timedOut(Step silent) {
        Counter.builder("saga.timeouts")
                .tag("step", silent.name().toLowerCase(Locale.ROOT))
                .register(registry)
                .increment();
    }
}