package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.TraceContexts;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;

// Son tarihi geçmiş bekleyen siparişleri bulur. Saati order tutar: sürecin yöneticisi o.
@Component
class OrderTimeoutJob {

    private final OrderRepository orders;
    private final OrderService orderService;
    private final TraceContexts traces;

    OrderTimeoutJob(OrderRepository orders, OrderService orderService, TraceContexts traces) {
        this.orders = orders;
        this.orderService = orderService;
        this.traces = traces;
    }

    // Zamanlayıcının her turu kendi trace'ini alır; ama her sipariş, KENDİ trace'inin devamı olan
    // ayrı bir span içinde işlenir. Böylece iptal ve telafi komutları siparişin hikâyesinde görünür.
    @Scheduled(fixedDelayString = "${order.timeout.check-ms:1000}")
    void run() {
        for (Order order : orders.findTop50ByStatusAndDeadlineBefore(OrderStatus.AWAITING_RESTAURANT, Instant.now())) {
            traces.continueTrace(order.getTraceparent(), "restaurant-timeout",
                    () -> orderService.onRestaurantTimeout(order.getId()));
        }
        for (Order order : orders.findTop50ByStatusAndDeadlineBefore(OrderStatus.ACCEPTED, Instant.now())) {
            traces.continueTrace(order.getTraceparent(), "courier-timeout",
                    () -> orderService.onCourierTimeout(order.getId()));
        }
    }
}