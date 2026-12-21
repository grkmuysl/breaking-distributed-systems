package com.gorkemuysal.trip;

import com.gorkemuysal.trip.car.CarReservationRepository;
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
@SpringBootTest
@DirtiesContext
class HappyPathTest {

    @Autowired TripOrchestrator orchestrator;
    @Autowired TripSagaRepository sagas;
    @Autowired FlightReservationRepository flights;
    @Autowired HotelReservationRepository hotels;
    @Autowired CarReservationRepository cars;
    @Autowired PaymentReservationRepository payments;

    @Test
    void allStepsSucceed_tripCompleted() {
        TripSaga trip = orchestrator.start("alice");
        assertThat(trip.getStatus()).isEqualTo(SagaStatus.STARTED);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(sagas.findById(trip.getId()).orElseThrow().getStatus()).isEqualTo(SagaStatus.COMPLETED));
        assertThat(flights.existsById(trip.getId())).isTrue();
        assertThat(hotels.existsById(trip.getId())).isTrue();
        assertThat(cars.existsById(trip.getId())).isTrue();
        assertThat(payments.existsById(trip.getId())).isTrue();
    }
}