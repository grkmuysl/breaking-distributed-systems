package com.gorkemuysal.food.payment;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class ConsistencyAuditTest {

    @Autowired ConsistencyAudit audit;
    @Autowired PaymentRepository payments;

    @Test
    void d2_twoPaymentsForOneOrder_isReported() {
        UUID doubled = UUID.randomUUID();
        payments.save(new Payment(doubled, "audit", 25050, PaymentStatus.CAPTURED, Instant.now()));
        payments.save(new Payment(doubled, "audit", 25050, PaymentStatus.CAPTURED, Instant.now()));

        UUID fine = UUID.randomUUID();
        payments.save(new Payment(fine, "audit", 25050, PaymentStatus.CAPTURED, Instant.now()));

        assertThat(audit.d2OrdersWithMoreThanOnePayment()).contains(doubled).doesNotContain(fine);
    }
}