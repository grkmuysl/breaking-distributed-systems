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
class HappyPathTest {

    @Autowired BookingService bookingService;
    @Autowired BookingRepository bookings;
    @Autowired RoomInventoryRepository rooms;
    @Autowired PaymentRepository payments;

    @Test
    void roomReserved_paymentTaken_bookingConfirmed() {
        rooms.save(new RoomInventory("double", 1));

        long start = System.currentTimeMillis();
        Booking booking = bookingService.request("alice", "double", 500);
        assertThat(booking.getStatus()).isEqualTo(BookingStatus.PENDING);   // sonuç henüz belli değil

        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(20)).untilAsserted(() ->
                assertThat(bookings.findById(booking.getId()).orElseThrow().getStatus()).isEqualTo(BookingStatus.CONFIRMED));
        System.out.println("saga completed in " + (System.currentTimeMillis() - start) + " ms");

        assertThat(rooms.findById("double").orElseThrow().getAvailable()).isZero();
        assertThat(payments.findById(booking.getId()).orElseThrow().getAmount()).isEqualTo(500);
    }
}