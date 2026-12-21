package com.gorkemuysal.hotel.room;

import com.gorkemuysal.hotel.messaging.EventType;
import com.gorkemuysal.hotel.messaging.KafkaTopics;
import com.gorkemuysal.hotel.messaging.Messaging;
import com.gorkemuysal.hotel.messaging.SagaEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class RoomInventoryService {

    private static final String SERVICE = "room-inventory";

    private final RoomInventoryRepository rooms;
    private final Messaging messaging;

    private final RoomReservationRepository reservations;

    public RoomInventoryService(RoomInventoryRepository rooms,  RoomReservationRepository reservations,Messaging messaging) {
        this.rooms = rooms;
        this.messaging = messaging;
        this.reservations = reservations;
    }

    @KafkaListener(topics = KafkaTopics.BOOKING_EVENTS, groupId = SERVICE)
    @Transactional
    public void onEvent(String payload) {
        SagaEvent event = messaging.parse(payload);
        switch (event.type()) {
            case BOOKING_REQUESTED -> {
                if (!messaging.firstTime(SERVICE, event)) return;
                rooms.lock(event.roomType());
                if (rooms.reserveOne(event.roomType()) == 1) {
                    reservations.save(new RoomReservation(event, ReservationStatus.HELD));
                    messaging.publish(SERVICE, event.next(EventType.ROOM_RESERVED));
                } else if (reservations.existsByRoomTypeAndStatus(event.roomType(), ReservationStatus.HELD)) {
                    reservations.save(new RoomReservation(event, ReservationStatus.WAITING));   // henüz "yok" deme
                } else {
                    messaging.publish(SERVICE, event.next(EventType.ROOM_UNAVAILABLE));
                }
            }
            case PAYMENT_REJECTED -> {
                if (!messaging.firstTime(SERVICE, event)) return;
                rooms.lock(event.roomType());
                if (reservations.markReleased(event.bookingId()) == 1) {
                    rooms.releaseOne(event.roomType());
                    settleWaiting(event.roomType());
                }
            }
            case PAYMENT_COMPLETED -> {
                if (!messaging.firstTime(SERVICE, event)) return;
                rooms.lock(event.roomType());
                if (reservations.markConfirmed(event.bookingId()) == 1) {
                    settleWaiting(event.roomType());
                }
            }
            default -> { }
        }
    }

    // Bir HELD sonuçlandı: sıradakine oda ver; oda da umut da kalmadıysa reddet
    private void settleWaiting(String roomType) {
        for (RoomReservation waiting : reservations.findByRoomTypeAndStatusOrderByCreatedAt(roomType, ReservationStatus.WAITING)) {
            if (rooms.reserveOne(roomType) == 1) {
                waiting.hold();
                messaging.publish(SERVICE, waiting.toEvent(EventType.ROOM_RESERVED));
            } else if (!reservations.existsByRoomTypeAndStatus(roomType, ReservationStatus.HELD)) {
                reservations.delete(waiting);
                messaging.publish(SERVICE, waiting.toEvent(EventType.ROOM_UNAVAILABLE));
            }
        }
    }
}