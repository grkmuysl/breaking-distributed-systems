package com.gorkemuysal.trip.hotel;

import com.gorkemuysal.trip.messaging.Command;
import com.gorkemuysal.trip.messaging.KafkaTopics;
import com.gorkemuysal.trip.messaging.Messaging;
import com.gorkemuysal.trip.messaging.Reply;
import com.gorkemuysal.trip.messaging.Step;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class HotelService {

    private final HotelReservationRepository reservations;
    private final Messaging messaging;

    public HotelService(HotelReservationRepository reservations, Messaging messaging) {
        this.reservations = reservations;
        this.messaging = messaging;
    }

    @KafkaListener(id = "hotel", topics = KafkaTopics.TRIP_COMMANDS, groupId = "hotel")
    @Transactional
    public void onCommand(String payload) {
        Command command = messaging.parse(payload, Command.class);
        if (command.step() != Step.HOTEL) return;                        // bana değil
        if (!messaging.firstTime("hotel", command.messageId())) return;  // inbox

        switch (command.action()) {
            case RESERVE -> reservations.save(new HotelReservation(command.tripId()));
            case CANCEL -> reservations.deleteById(command.tripId());   // telafi
        }
        messaging.send(Reply.success(command));                           // outbox: "ayırdım"
    }
}