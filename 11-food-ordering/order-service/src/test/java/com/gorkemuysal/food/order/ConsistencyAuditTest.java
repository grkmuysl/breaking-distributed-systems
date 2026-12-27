package com.gorkemuysal.food.order;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

// Denetçi bozuk durumu yakalamalı, ama "henüz yolda" olanı bozuk saymamalı.
// Zaman aşımı işi bu testte kapalı (1 saatte bir): bozuk durumu bilerek biz oluşturuyoruz.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "order.timeout.check-ms=3600000")
class ConsistencyAuditTest {

    @Autowired ConsistencyAudit audit;
    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired TransactionTemplate tx;

    @Test
    void d1_orderLongPastItsDeadline_isReported() {
        Order stuck = waitingForRestaurantWithDeadline(Instant.now().minus(Duration.ofMinutes(5)));

        assertThat(audit.d1OverdueWaitingOrders(Duration.ofMinutes(1))).contains(stuck.getId());
    }

    @Test
    void d1_orderJustPastItsDeadline_isNotReportedYet() {
        // Süresi 10 sn önce doldu: zaman aşımı işi birazdan iptal edecek. Bu "yolda", bozuk değil.
        Order onItsWay = waitingForRestaurantWithDeadline(Instant.now().minus(Duration.ofSeconds(10)));

        assertThat(audit.d1OverdueWaitingOrders(Duration.ofMinutes(1))).doesNotContain(onItsWay.getId());
    }

    private Order waitingForRestaurantWithDeadline(Instant deadline) {
        Order order = orderService.place("audit", "pizza-place", TestOrders.oneLine(25050));
        tx.executeWithoutResult(s -> orders.startWaitingForRestaurant(order.getId(), deadline));
        return order;
    }
}