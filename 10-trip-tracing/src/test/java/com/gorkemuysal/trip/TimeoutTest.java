package com.gorkemuysal.trip;

import com.gorkemuysal.trip.flight.FlightReservationRepository;
import com.gorkemuysal.trip.hotel.HotelReservationRepository;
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
@SpringBootTest(properties = "saga.timeout-ms=2000")
@DirtiesContext
class TimeoutTest {

    @Autowired TripOrchestrator orchestrator;
    @Autowired TripSagaRepository sagas;
    @Autowired FlightReservationRepository flights;
    @Autowired HotelReservationRepository hotels;
    @Autowired KafkaListenerEndpointRegistry listeners;

    @Test
    void hotelSilent_tripCancelled_noGhostReservation() {
        listeners.getListenerContainer("hotel").stop();
        System.out.println("--- hotel DOWN");
        TripSaga trip = orchestrator.start("alice");

        awaitStatus(trip, SagaStatus.COMPENSATING);          // beklemekten vazgeçtik

        System.out.println("--- hotel UP");
        listeners.getListenerContainer("hotel").start();     // otel bekleyen komutları okuyor
        awaitStatus(trip, SagaStatus.FAILED);

        assertThat(hotels.existsById(trip.getId())).isFalse();   // sahipsiz oda kalmadı
        assertThat(flights.existsById(trip.getId())).isFalse();
    }

    private void awaitStatus(TripSaga trip, SagaStatus expected) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(sagas.findById(trip.getId()).orElseThrow().getStatus()).isEqualTo(expected));
    }
}