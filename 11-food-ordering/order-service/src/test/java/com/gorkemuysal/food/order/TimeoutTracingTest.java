package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Zamanlayıcının yazdığı komutlar, zamanlayıcının değil SİPARİŞİN trace'inde olmalı.
// Aynı turda iptal edilen iki sipariş, iki ayrı trace'e düşmeli.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = {"order.restaurant.timeout=2s", "order.timeout.check-ms=200"})
class TimeoutTracingTest {

    @Autowired Tracer tracer;
    @Autowired OrderService orderService;
    @Autowired OutboxEventRepository outbox;
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void restaurantTimeout_cancelCommandsCarryEachOrdersOwnTrace() {
        Placed first = placeInOwnTrace("ece");
        Placed second = placeInOwnTrace("can");

        // İkisi de restoranı beklemeye geçsin; restoran hiç cevap vermeyecek
        paymentAuthorized(first.orderId());
        paymentAuthorized(second.orderId());

        await().atMost(Duration.ofSeconds(15)).until(() ->
                hasRow(first.orderId(), "CancelTicket") && hasRow(second.orderId(), "CancelTicket"));

        for (Placed placed : new Placed[]{first, second}) {
            assertThat(traceIdOf(row(placed.orderId(), "ReleasePayment"))).isEqualTo(placed.traceId());
            assertThat(traceIdOf(row(placed.orderId(), "CancelTicket"))).isEqualTo(placed.traceId());
        }
        assertThat(first.traceId()).isNotEqualTo(second.traceId());
    }

    private record Placed(UUID orderId, String traceId) {}

    // Müşterinin isteğini taklit eder: sipariş kendi trace'i içinde verilir
    private Placed placeInOwnTrace(String customer) {
        Span span = tracer.nextSpan().name("place-order").start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            Order order = orderService.place(customer, "sleepy-kitchen", TestOrders.oneLine(25050));
            return new Placed(order.getId(), span.context().traceId());
        } finally {
            span.end();
        }
    }

    private void paymentAuthorized(UUID orderId) {
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.events", orderId.toString(), """
                {"orderId":"%s","paymentId":"%s"}""".formatted(orderId, UUID.randomUUID()));
        record.headers().add("type", "PaymentAuthorized".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }

    private boolean hasRow(UUID orderId, String type) {
        return outbox.findByAggregateId(orderId).stream().anyMatch(e -> e.getType().equals(type));
    }

    private OutboxEvent row(UUID orderId, String type) {
        return outbox.findByAggregateId(orderId).stream()
                .filter(e -> e.getType().equals(type)).findFirst().orElseThrow();
    }

    // 00-<traceId>-<spanId>-<flags> → traceId
    private static String traceIdOf(OutboxEvent event) {
        assertThat(event.getTraceparent()).isNotNull();
        return event.getTraceparent().split("-")[1];
    }
}