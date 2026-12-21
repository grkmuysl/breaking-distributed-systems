package com.gorkemuysal.hotel.booking;

import com.gorkemuysal.hotel.messaging.EventType;
import com.gorkemuysal.hotel.messaging.KafkaTopics;
import com.gorkemuysal.hotel.messaging.Messaging;
import com.gorkemuysal.hotel.messaging.SagaEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class BookingService {

    private static final String SERVICE = "booking";

    private final BookingRepository bookings;
    private final Messaging messaging;

    public BookingService(BookingRepository bookings, Messaging messaging) {
        this.bookings = bookings;
        this.messaging = messaging;
    }

    // Saga'yı başlatır: rezervasyon PENDING, gerisi olaylarla ilerleyecek
    @Transactional
    public Booking request(String userId, String roomType, int amount) {
        Booking booking = bookings.save(new Booking(UUID.randomUUID().toString(), userId, roomType, amount));
        messaging.publish(SERVICE, SagaEvent.first(EventType.BOOKING_REQUESTED, booking.getId(), userId, roomType, amount));
        return booking;
    }

    @KafkaListener(topics = KafkaTopics.BOOKING_EVENTS, groupId = SERVICE)
    @Transactional
    public void onEvent(String payload) {
        SagaEvent event = messaging.parse(payload);
        switch (event.type()) {
            case PAYMENT_COMPLETED -> {
                if (!messaging.firstTime(SERVICE, event)) return;
                bookings.findById(event.bookingId()).orElseThrow().confirm();
                messaging.publish(SERVICE, event.next(EventType.BOOKING_CONFIRMED));
            }
            case PAYMENT_REJECTED, ROOM_UNAVAILABLE ->  {
                if (!messaging.firstTime(SERVICE, event)) return;
                bookings.findById(event.bookingId()).orElseThrow().reject();
            }
            default -> { }   // beni ilgilendirmiyor
        }
    }
}