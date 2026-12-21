package com.gorkemuysal.trip;

import com.gorkemuysal.trip.flight.FlightReservationRepository;
import com.gorkemuysal.trip.hotel.HotelReservationRepository;
import com.gorkemuysal.trip.orchestrator.SagaStatus;
import com.gorkemuysal.trip.orchestrator.TripOrchestrator;
import com.gorkemuysal.trip.orchestrator.TripSaga;
import com.gorkemuysal.trip.orchestrator.TripSagaRepository;
import com.gorkemuysal.trip.payment.PaymentReservationRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "car.available=false")
@DirtiesContext
class CompensationTest {

    @Autowired TripOrchestrator orchestrator;
    @Autowired TripSagaRepository sagas;
    @Autowired FlightReservationRepository flights;
    @Autowired HotelReservationRepository hotels;
    @Autowired PaymentReservationRepository payments;

    @Test
    void noCar_hotelAndFlightCancelled() {
        TripSaga trip = orchestrator.start("bob");

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(sagas.findById(trip.getId()).orElseThrow().getStatus()).isEqualTo(SagaStatus.FAILED));
        assertThat(hotels.existsById(trip.getId())).isFalse();
        assertThat(flights.existsById(trip.getId())).isFalse();
        assertThat(payments.existsById(trip.getId())).isFalse();   // para hiç çekilmedi
    }
}