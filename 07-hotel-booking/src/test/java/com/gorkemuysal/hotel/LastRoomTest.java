package com.gorkemuysal.hotel;

import com.gorkemuysal.hotel.booking.Booking;
import com.gorkemuysal.hotel.booking.BookingRepository;
import com.gorkemuysal.hotel.booking.BookingService;
import com.gorkemuysal.hotel.booking.BookingStatus;
import com.gorkemuysal.hotel.room.RoomInventory;
import com.gorkemuysal.hotel.room.RoomInventoryRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "payment.processing-delay-ms=2000")
@DirtiesContext
class LastRoomTest {

    @Autowired BookingService bookingService;
    @Autowired BookingRepository bookings;
    @Autowired RoomInventoryRepository rooms;

    @Test
    void firstPaymentRejected_waitingCustomerGetsRoom() {
        rooms.save(new RoomInventory("suite", 1));

        Booking alice = bookingService.request("alice", "suite", 5000);   // ödemesi reddedilecek
        awaitRoomTaken("suite");
        Booking bob = bookingService.request("bob", "suite", 500);        // Alice'in ödemesi sürerken geldi

        awaitStatus(alice, BookingStatus.REJECTED);
        awaitStatus(bob, BookingStatus.CONFIRMED);
        assertThat(rooms.findById("suite").orElseThrow().getAvailable()).isZero();
    }

    @Test
    void firstPaymentCompleted_waitingCustomerRejected() {
        rooms.save(new RoomInventory("double", 1));

        Booking alice = bookingService.request("alice", "double", 500);
        awaitRoomTaken("double");
        Booking bob = bookingService.request("bob", "double", 500);

        awaitStatus(alice, BookingStatus.CONFIRMED);
        awaitStatus(bob, BookingStatus.REJECTED);
        assertThat(rooms.findById("double").orElseThrow().getAvailable()).isZero();
    }

    private void awaitRoomTaken(String roomType) {
        await().atMost(Duration.ofSeconds(10)).until(() -> rooms.findById(roomType).orElseThrow().getAvailable() == 0);
    }

    private void awaitStatus(Booking booking, BookingStatus expected) {
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(bookings.findById(booking.getId()).orElseThrow().getStatus()).isEqualTo(expected));
    }
}