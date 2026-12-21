package com.gorkemuysal.hotel.booking;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/bookings")
public class BookingController {

    public record BookingRequest(String userId, String roomType, int amount) { }

    public record BookingResponse(String id, BookingStatus status) { }

    private final BookingService bookingService;
    private final BookingRepository bookings;

    public BookingController(BookingService bookingService, BookingRepository bookings) {
        this.bookingService = bookingService;
        this.bookings = bookings;
    }

    // 202 Accepted: istek alındı ama sonuç henüz belli değil
    @PostMapping
    ResponseEntity<BookingResponse> create(@RequestBody BookingRequest request) {
        Booking booking = bookingService.request(request.userId(), request.roomType(), request.amount());
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(new BookingResponse(booking.getId(), booking.getStatus()));
    }

    @GetMapping("/{id}")
    ResponseEntity<BookingResponse> get(@PathVariable String id) {
        return ResponseEntity.of(bookings.findById(id).map(b -> new BookingResponse(b.getId(), b.getStatus())));
    }
}