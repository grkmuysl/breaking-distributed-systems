package com.gorkemuysal.trip;

import com.gorkemuysal.trip.flight.FlightReservationRepository;
import com.gorkemuysal.trip.orchestrator.SagaStatus;
import com.gorkemuysal.trip.orchestrator.TripOrchestrator;
import com.gorkemuysal.trip.orchestrator.TripSaga;
import com.gorkemuysal.trip.orchestrator.TripSagaRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
@DirtiesContext
class OrchestratorDownTest {

    @Autowired TripOrchestrator orchestrator;
    @Autowired TripSagaRepository sagas;
    @Autowired FlightReservationRepository flights;
    @Autowired KafkaListenerEndpointRegistry listeners;

    @Test
    void orchestratorDown_sagaResumesWhereItLeftOff() throws Exception {
        listeners.getListenerContainer("orchestrator").stop();          // orkestratör cevapları okumuyor
        System.out.println("--- orchestrator DOWN");

        TripSaga trip = orchestrator.start("alice");
        await().atMost(Duration.ofSeconds(20)).until(() -> flights.existsById(trip.getId()));   // uçuş yine de çalıştı
        Thread.sleep(2000);
        System.out.println("--- status while down: " + status(trip));
        assertThat(status(trip)).isEqualTo(SagaStatus.STARTED);         // cevap geldi ama okuyan yok

        System.out.println("--- orchestrator UP");
        listeners.getListenerContainer("orchestrator").start();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(status(trip)).isEqualTo(SagaStatus.COMPLETED));
    }

    private SagaStatus status(TripSaga trip) {
        return sagas.findById(trip.getId()).orElseThrow().getStatus();
    }
}