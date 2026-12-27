package com.gorkemuysal.food.courier;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class ConsistencyAuditTest {

    @Autowired ConsistencyAudit audit;
    @Autowired CourierRepository couriers;
    @Autowired TransactionTemplate tx;

    @Test
    void d3_twoCouriersCarryingTheSameOrder_isReported() {
        UUID doubled = UUID.randomUUID();
        Courier first = couriers.save(new Courier("audit-1"));
        Courier second = couriers.save(new Courier("audit-2"));
        tx.executeWithoutResult(s -> {
            couriers.claim(first.getId(), doubled);
            couriers.claim(second.getId(), doubled);
        });

        UUID fine = UUID.randomUUID();
        Courier third = couriers.save(new Courier("audit-3"));
        tx.executeWithoutResult(s -> couriers.claim(third.getId(), fine));

        assertThat(audit.d3OrdersWithMoreThanOneBusyCourier()).contains(doubled).doesNotContain(fine);
    }
}