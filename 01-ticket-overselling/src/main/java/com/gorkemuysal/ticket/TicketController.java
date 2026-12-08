package com.gorkemuysal.ticket;

import com.gorkemuysal.ticket.service.TicketService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Locale;
import java.util.Map;

@RestController
@RequestMapping("/events")
public class TicketController {

    private final Map<String, TicketService> services;

    public TicketController(Map<String, TicketService> services) {
        this.services = services;
    }

    @PostMapping("/{id}/purchase")
    public ResponseEntity<?> purchaseTicket(@PathVariable Long id,
                                            @RequestParam(defaultValue = "naive") String strategy) {
        String key = strategy.toLowerCase(Locale.ROOT);
        TicketService selectedService = services.get(key);

        if (selectedService == null) {
            return ResponseEntity
                    .status(HttpStatus.BAD_REQUEST)
                    .body(Map.of(
                            "status", HttpStatus.BAD_REQUEST.value(),
                            "error", "Bad Request",
                            "message", "Unknown strategy: " + strategy + ". Available: " + services.keySet()));
        }

        selectedService.purchase(id);

        return ResponseEntity.ok(Map.of(
                "eventId", id,
                "strategy", key,
                "status", "PURCHASED",
                "message", "Ticket purchase successful."));
    }
}
