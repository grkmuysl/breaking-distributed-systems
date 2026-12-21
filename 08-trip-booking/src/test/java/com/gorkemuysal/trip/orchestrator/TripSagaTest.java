package com.gorkemuysal.trip.orchestrator;

import org.junit.jupiter.api.Test;

import static com.gorkemuysal.trip.orchestrator.SagaStatus.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TripSagaTest {

    private final TripSaga saga = new TripSaga("trip-1", "alice");

    @Test
    void happyPath() {
        saga.moveTo(FLIGHT_RESERVED);
        saga.moveTo(HOTEL_RESERVED);
        saga.moveTo(CAR_RESERVED);
        saga.moveTo(COMPLETED);

        assertThat(saga.getStatus()).isEqualTo(COMPLETED);
    }

    @Test
    void carFails_sagaIsCompensated() {
        saga.moveTo(FLIGHT_RESERVED);
        saga.moveTo(HOTEL_RESERVED);
        saga.moveTo(COMPENSATING);
        saga.moveTo(FAILED);

        assertThat(saga.getStatus()).isEqualTo(FAILED);
    }

    @Test
    void stepCannotBeSkipped() {
        assertThatThrownBy(() -> saga.moveTo(COMPLETED))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("STARTED → COMPLETED");
        assertThat(saga.getStatus()).isEqualTo(STARTED);   // durum değişmedi
    }

    @Test
    void lateReplyCannotReviveCompensatingSaga() {
        saga.moveTo(FLIGHT_RESERVED);
        saga.moveTo(COMPENSATING);

        // otelin "ayırdım" cevabı geç geldi
        assertThatThrownBy(() -> saga.moveTo(HOTEL_RESERVED)).isInstanceOf(IllegalStateException.class);
        assertThat(saga.getStatus()).isEqualTo(COMPENSATING);
    }
}