package com.gorkemuysal.trip.orchestrator;

import com.gorkemuysal.trip.messaging.*;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class TripOrchestrator {

    private final TripSagaRepository sagas;
    private final Messaging messaging;

    public TripOrchestrator(TripSagaRepository sagas, Messaging messaging) {
        this.sagas = sagas;
        this.messaging = messaging;
    }

    // Durum kaydı ve ilk komut aynı transaction'da
    @Transactional
    public TripSaga start(String userId) {
        TripSaga saga = sagas.save(new TripSaga(UUID.randomUUID().toString(), userId));
        messaging.send(Command.reserve(saga.getId(), Step.FLIGHT));
        return saga;
    }

    // Bir servisten cevap geldi: defteri ilerlet
    @KafkaListener(id = "orchestrator", topics = KafkaTopics.TRIP_REPLIES, groupId = "orchestrator")
    @Transactional
    public void onReply(String payload) {
        Reply reply = messaging.parse(payload, Reply.class);
        if (!messaging.firstTime("orchestrator", reply.messageId())) return;

        TripSaga saga = sagas.findById(reply.tripId()).orElseThrow();
        if (reply.action() == Command.Action.RESERVE && saga.getStatus() == SagaStatus.COMPENSATING) {
            return;                                        // geç kalan cevap: biz çoktan vazgeçtik
        }

        if (reply.action() == Command.Action.CANCEL) {
            cancelStepBefore(reply.step(), saga);          // bu iptal bitti, bir öncekine geç
        } else if (reply.success()) {
            reserveStepAfter(reply.step(), saga);          // ileri
        } else {
            if (reply.step() != Step.FLIGHT) {
                saga.moveTo(SagaStatus.COMPENSATING);
            }
            cancelStepBefore(reply.step(), saga);          // geri dönmeye başla
        }
    }

    // İleri: deftere yaz, sıradakini iste
    private void reserveStepAfter(Step step, TripSaga saga) {
        switch (step) {
            case FLIGHT -> {
                saga.moveTo(SagaStatus.FLIGHT_RESERVED);
                messaging.send(Command.reserve(saga.getId(), Step.HOTEL));
            }
            case HOTEL -> {
                saga.moveTo(SagaStatus.HOTEL_RESERVED);
                messaging.send(Command.reserve(saga.getId(), Step.CAR));
            }
            case CAR -> {
                saga.moveTo(SagaStatus.CAR_RESERVED);
                messaging.send(Command.reserve(saga.getId(), Step.PAYMENT));
            }
            case PAYMENT -> saga.moveTo(SagaStatus.COMPLETED);
        }
    }

    // Geri: bir önceki adımı iptal et; önceki adım kalmadıysa bitti
    private void cancelStepBefore(Step step, TripSaga saga) {
        switch (step) {
            case PAYMENT -> messaging.send(Command.cancel(saga.getId(), Step.CAR));
            case CAR -> messaging.send(Command.cancel(saga.getId(), Step.HOTEL));
            case HOTEL -> messaging.send(Command.cancel(saga.getId(), Step.FLIGHT));
            case FLIGHT -> saga.moveTo(SagaStatus.FAILED);
        }
    }
}