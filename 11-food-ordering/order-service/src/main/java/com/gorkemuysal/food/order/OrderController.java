package com.gorkemuysal.food.order;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {

    // expectedTotalKurus: müşterinin ekranda gördüğü toplam. Fiyat kaynağı DEĞİL, yalnızca onay.
    record PlaceOrder(String customerId, String restaurantId, List<Pricing.Requested> lines, long expectedTotalKurus) {}

    // 409 gövdesi: uygulama "fiyat değişti, yeni toplam şu" ekranını bununla gösterir
    record PriceChanged(String error, long totalKurus, List<OrderLine> lines) {}

    private final OrderService orderService;
    private final OrderRepository orders;
    private final Pricing pricing;

    public OrderController(OrderService orderService, OrderRepository orders, Pricing pricing) {
        this.orderService = orderService;
        this.orders = orders;
        this.pricing = pricing;
    }

    @PostMapping
    ResponseEntity<?> place(@RequestBody PlaceOrder request) {
        if (request.lines() == null || request.lines().isEmpty()
                || request.lines().stream().anyMatch(l -> l.itemId() == null || l.quantity() <= 0)) {
            return ResponseEntity.badRequest().body(Map.of("error", "INVALID_LINES"));
        }

        List<OrderLine> lines;
        try {
            lines = pricing.price(request.restaurantId(), request.lines());
        } catch (Pricing.UnknownItemException e) {
            return ResponseEntity.badRequest().body(Map.of("error", "UNKNOWN_ITEM", "itemId", e.itemId));
        }

        long total = lines.stream().mapToLong(OrderLine::lineTotalKurus).sum();
        if (total != request.expectedTotalKurus()) {
            // Müşteri başka bir tutar gördü: onayı olmadan bu tutarı çekemeyiz
            return ResponseEntity.status(HttpStatus.CONFLICT).body(new PriceChanged("PRICE_CHANGED", total, lines));
        }

        Order order = orderService.place(request.customerId(), request.restaurantId(), lines);
        return ResponseEntity.status(HttpStatus.CREATED).body(order);
    }

    @GetMapping("/{id}")
    Order get(@PathVariable UUID id) {
        return orders.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}