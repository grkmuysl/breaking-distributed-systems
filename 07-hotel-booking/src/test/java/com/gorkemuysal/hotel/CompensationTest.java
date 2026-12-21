package com.gorkemuysal.hotel;

import com.gorkemuysal.hotel.booking.Booking;
import com.gorkemuysal.hotel.booking.BookingRepository;
import com.gorkemuysal.hotel.booking.BookingService;
import com.gorkemuysal.hotel.booking.BookingStatus;
import com.gorkemuysal.hotel.payment.PaymentRepository;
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
@SpringBootTest
@DirtiesContext
class CompensationTest {

    @Autowired BookingService bookingService;
    @Autowired BookingRepository bookings;
    @Autowired RoomInventoryRepository rooms;
    @Autowired PaymentRepository payments;

    @Test
    void paymentRejected_roomReleased_bookingRejected() {
        rooms.save(new RoomInventory("suite", 1));

        Booking booking = bookingService.request("bob", "suite", 5000);   // limit 1000

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(bookings.findById(booking.getId()).orElseThrow().getStatus()).isEqualTo(BookingStatus.REJECTED);
            assertThat(rooms.findById("suite").orElseThrow().getAvailable()).isEqualTo(1);   // oda geri geldi
        });
        assertThat(payments.findById(booking.getId())).isEmpty();
    }
}