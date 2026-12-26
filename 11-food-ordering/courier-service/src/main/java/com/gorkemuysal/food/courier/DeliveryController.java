package com.gorkemuysal.food.courier;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

// Kuryenin uygulamasının konuştuğu uç nokta
@RestController
@RequestMapping("/couriers/{courierId}/deliveries")
class DeliveryController {

    private final Dispatcher dispatcher;

    DeliveryController(Dispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    @PostMapping("/{orderId}/delivered")
    ResponseEntity<Void> delivered(@PathVariable UUID courierId, @PathVariable UUID orderId) {
        return switch (dispatcher.complete(orderId, courierId)) {
            case COMPLETED, ALREADY_COMPLETED -> ResponseEntity.ok().build();
            case CONFLICT -> ResponseEntity.status(409).build();   // iptal edilmiş ya da başka kuryenin teslimatı
            case NOT_FOUND -> ResponseEntity.notFound().build();
        };
    }
}