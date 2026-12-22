package com.gorkemuysal.trip.api;

import com.gorkemuysal.trip.orchestrator.TripOrchestrator;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class TripController {

    private final TripOrchestrator orchestrator;

    public TripController(TripOrchestrator orchestrator) {
        this.orchestrator = orchestrator;
    }

    // Müşteri "paketi ayır" diyor: trace burada başlıyor
    @PostMapping("/trips")
    String book(@RequestParam String userId) {
        return orchestrator.start(userId).getId();
    }
}