package com.gorkemuysal.food.restaurant;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

// Restoranın tabletinin konuştuğu uç noktalar
@RestController
@RequestMapping("/tickets")
class TicketController {

    record TicketView(UUID orderId, TicketStatus status) {}

    private final TicketService ticketService;
    private final TicketRepository tickets;

    TicketController(TicketService ticketService, TicketRepository tickets) {
        this.ticketService = ticketService;
        this.tickets = tickets;
    }

    @PostMapping("/{orderId}/accept")
    ResponseEntity<TicketView> accept(@PathVariable UUID orderId) {
        return respond(orderId, ticketService.decide(orderId, TicketStatus.ACCEPTED));
    }

    @PostMapping("/{orderId}/reject")
    ResponseEntity<TicketView> reject(@PathVariable UUID orderId) {
        return respond(orderId, ticketService.decide(orderId, TicketStatus.REJECTED));
    }

    // Cevabın gövdesinde fişin GÜNCEL durumu var: 409 alan tablet "bu fiş zaten ACCEPTED" bilgisini görür.
    private ResponseEntity<TicketView> respond(UUID orderId, TicketService.Outcome outcome) {
        HttpStatus status = switch (outcome) {
            case DECIDED, ALREADY_DECIDED -> HttpStatus.OK;
            case CONFLICT -> HttpStatus.CONFLICT;
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
        };
        if (outcome == TicketService.Outcome.NOT_FOUND) {
            return ResponseEntity.status(status).build();
        }
        Ticket ticket = tickets.findOneByOrderId(orderId).orElseThrow();
        return ResponseEntity.status(status).body(new TicketView(orderId, ticket.getStatus()));
    }
}