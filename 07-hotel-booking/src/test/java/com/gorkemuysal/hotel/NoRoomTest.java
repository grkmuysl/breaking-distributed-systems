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
class NoRoomTest {

    @Autowired BookingService bookingService;
    @Autowired BookingRepository bookings;
    @Autowired RoomInventoryRepository rooms;
    @Autowired PaymentRepository payments;

    @Test
    void noRoomAvailable_bookingRejected_paymentNeverTaken() {
        rooms.save(new RoomInventory("double", 0));   // otel dolu

        Booking booking = bookingService.request("carol", "double", 500);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(bookings.findById(booking.getId()).orElseThrow().getStatus()).isEqualTo(BookingStatus.REJECTED));
        assertThat(payments.findById(booking.getId())).isEmpty();
        assertThat(rooms.findById("double").orElseThrow().getAvailable()).isZero();
    }
}