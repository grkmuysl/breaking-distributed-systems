package com.gorkemuysal.food.order;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;

// Son tarihi geçmiş bekleyen siparişleri bulur. Saati order tutar: sürecin yöneticisi o.
@Component
class OrderTimeoutJob {

    private final OrderRepository orders;
    private final OrderService orderService;

    OrderTimeoutJob(OrderRepository orders, OrderService orderService) {
        this.orders = orders;
        this.orderService = orderService;
    }

    @Scheduled(fixedDelayString = "${order.timeout.check-ms:1000}")
    void run() {
        for (Order order : orders.findTop50ByStatusAndDeadlineBefore(OrderStatus.AWAITING_RESTAURANT, Instant.now())) {
            orderService.onRestaurantTimeout(order.getId());
        }
        for (Order order : orders.findTop50ByStatusAndDeadlineBefore(OrderStatus.ACCEPTED, Instant.now())) {
            orderService.onCourierTimeout(order.getId());
        }
    }
}