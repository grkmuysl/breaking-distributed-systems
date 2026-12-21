package com.gorkemuysal.hotel;

import com.gorkemuysal.hotel.booking.Booking;
import com.gorkemuysal.hotel.booking.BookingService;
import com.gorkemuysal.hotel.messaging.EventType;
import com.gorkemuysal.hotel.messaging.KafkaTopics;
import com.gorkemuysal.hotel.messaging.ProcessedMessageRepository;
import com.gorkemuysal.hotel.messaging.SagaEvent;
import com.gorkemuysal.hotel.room.RoomInventory;
import com.gorkemuysal.hotel.room.RoomInventoryRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
@DirtiesContext
class DuplicateCompensationTest {

    @Autowired BookingService bookingService;
    @Autowired RoomInventoryRepository rooms;
    @Autowired ProcessedMessageRepository inbox;
    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired JsonMapper json;

    @Test
    void compensationRepeatedWithNewEventId_roomReleasedOnce() throws Exception {
        rooms.save(new RoomInventory("suite", 1));

        // 1. Normal telafi: oda 1 → 0 → 1
        Booking booking = bookingService.request("bob", "suite", 5000);
        await().atMost(Duration.ofSeconds(30)).until(() -> inbox.count() == 4);   // room 2 + payment 1 + booking 1 olay işledi
        assertThat(rooms.findById("suite").orElseThrow().getAvailable()).isEqualTo(1);

        // 2. Aynı telafi, YENİ eventId ile tekrar geliyor (ör. biri olayı elle yeniden yayınladı)
        SagaEvent repeated = SagaEvent.first(EventType.PAYMENT_REJECTED, booking.getId(), "bob", "suite", 5000);
        kafkaTemplate.send(KafkaTopics.BOOKING_EVENTS, booking.getId(), json.writeValueAsString(repeated)).get();
        await().atMost(Duration.ofSeconds(30)).until(() -> inbox.existsById("room-inventory:" + repeated.eventId()));

        int available = rooms.findById("suite").orElseThrow().getAvailable();
        System.out.println("rooms after repeated compensation: " + available);
        assertThat(available).isEqualTo(1);   // otelde sadece 1 oda var
    }
}