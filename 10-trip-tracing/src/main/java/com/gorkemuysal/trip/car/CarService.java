package com.gorkemuysal.trip.car;

import com.gorkemuysal.trip.messaging.Command;
import com.gorkemuysal.trip.messaging.KafkaTopics;
import com.gorkemuysal.trip.messaging.Messaging;
import com.gorkemuysal.trip.messaging.Reply;
import com.gorkemuysal.trip.messaging.Step;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.ThreadLocalRandom;

@Service
public class CarService {

    private final CarReservationRepository reservations;
    private final Messaging messaging;
    private final double availability;

    public CarService(CarReservationRepository reservations, Messaging messaging,
                      @Value("${car.availability:1.0}") double availability) {   // 1.0 = hep var, 0.8 = %20 yok
        this.reservations = reservations;
        this.messaging = messaging;
        this.availability = availability;
    }

    @KafkaListener(topics = KafkaTopics.TRIP_COMMANDS, groupId = "car")
    @Transactional
    public void onCommand(String payload) {
        Command command = messaging.parse(payload, Command.class);
        if (command.step() != Step.CAR) return;                        // bana değil
        if (!messaging.firstTime("car", command.messageId())) return;  // inbox

        if (command.action() == Command.Action.RESERVE && ThreadLocalRandom.current().nextDouble() >= availability) {
            messaging.send(Reply.failure(command));   // "bulamadım" da bir cevaptır
            return;
        }
        switch (command.action()) {
            case RESERVE -> reservations.save(new CarReservation(command.tripId()));
            case CANCEL -> reservations.deleteById(command.tripId());   // telafi
        }
        messaging.send(Reply.success(command));
    }
}