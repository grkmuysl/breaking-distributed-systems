package com.gorkemuysal.trip.payment;

import com.gorkemuysal.trip.messaging.Command;
import com.gorkemuysal.trip.messaging.KafkaTopics;
import com.gorkemuysal.trip.messaging.Messaging;
import com.gorkemuysal.trip.messaging.Reply;
import com.gorkemuysal.trip.messaging.Step;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private final PaymentReservationRepository reservations;
    private final Messaging messaging;

    public PaymentService(PaymentReservationRepository reservations, Messaging messaging) {
        this.reservations = reservations;
        this.messaging = messaging;
    }

    @KafkaListener(topics = KafkaTopics.TRIP_COMMANDS, groupId = "payment")
    @Transactional
    public void onCommand(String payload) {
        Command command = messaging.parse(payload, Command.class);
        if (command.step() != Step.PAYMENT) return;                        // bana değil
        if (!messaging.firstTime("payment", command.messageId())) return;  // inbox

        switch (command.action()) {
            case RESERVE -> reservations.save(new PaymentReservation(command.tripId()));
            case CANCEL -> reservations.deleteById(command.tripId());   // para iadesi
        }
        messaging.send(Reply.success(command));                           // outbox: "ayırdım"
    }
}