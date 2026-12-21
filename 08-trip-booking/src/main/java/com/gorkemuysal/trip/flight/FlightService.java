package com.gorkemuysal.trip.flight;

import com.gorkemuysal.trip.messaging.Command;
import com.gorkemuysal.trip.messaging.KafkaTopics;
import com.gorkemuysal.trip.messaging.Messaging;
import com.gorkemuysal.trip.messaging.Reply;
import com.gorkemuysal.trip.messaging.Step;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class FlightService {

    private final FlightReservationRepository reservations;
    private final Messaging messaging;

    public FlightService(FlightReservationRepository reservations, Messaging messaging) {
        this.reservations = reservations;
        this.messaging = messaging;
    }

    @KafkaListener(topics = KafkaTopics.TRIP_COMMANDS, groupId = "flight")
    @Transactional
    public void onCommand(String payload) {
        Command command = messaging.parse(payload, Command.class);
        if (command.step() != Step.FLIGHT) return;                        // bana değil
        if (!messaging.firstTime("flight", command.messageId())) return;  // inbox

        switch (command.action()) {
            case RESERVE -> reservations.save(new FlightReservation(command.tripId()));
            case CANCEL -> reservations.deleteById(command.tripId());   // telafi
        }
        messaging.send(Reply.success(command));                           // outbox: "ayırdım"
    }
}