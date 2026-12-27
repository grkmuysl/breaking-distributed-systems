package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.web.client.RestClient;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Bir siparişin yolculuğu tek bir trace id ile izlenebilmeli: HTTP isteği → outbox → Kafka → sonraki servis.
// traceparent biçimi (W3C): 00-<32 hex traceId>-<16 hex spanId>-01
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TracingTest {

    @LocalServerPort int port;
    @Autowired Tracer tracer;
    @Autowired OrderService orderService;
    @Autowired MenuCopyRepository menuCopy;
    @Autowired OutboxEventRepository outbox;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired ConsumerFactory<String, String> consumerFactory;

    @Test
    void messageWrittenInsideATrace_outboxRemembersTheTrace() {
        Span span = tracer.nextSpan().name("test").start();
        Order order;
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            order = orderService.place("lale", "pizza-place", TestOrders.oneLine(25050));
        } finally {
            span.end();
        }

        assertThat(traceIdOf(outboxRow(order.getId(), "AuthorizePayment").getTraceparent()))
                .isEqualTo(span.context().traceId());
    }

    @Test
    void httpRequestWithTraceparent_traceContinuesIntoOutbox() {
        UUID pizza = UUID.randomUUID();
        menuCopy.save(new MenuCopyItem(pizza, "pizza-place", "Margherita", 18000));
        String traceId = randomHex(16);

        // Uygulama (ya da önündeki API geçidi) isteğe traceparent başlığı ekler
        String body = RestClient.create("http://localhost:" + port)
                .post().uri("/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .header("traceparent", "00-" + traceId + "-" + randomHex(8) + "-01")
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .body("""
                        {"customerId":"mert","restaurantId":"pizza-place","expectedTotalKurus":18000,
                         "lines":[{"itemId":"%s","quantity":1}]}""".formatted(pizza))
                .retrieve().body(String.class);
        UUID orderId = UUID.fromString(body.replaceAll(".*\"id\":\"([^\"]+)\".*", "$1"));

        assertThat(traceIdOf(outboxRow(orderId, "AuthorizePayment").getTraceparent())).isEqualTo(traceId);
    }

    @Test
    void relay_carriesTheTraceToKafka() {
        Span span = tracer.nextSpan().name("test").start();
        Order order;
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            order = orderService.place("nil", "pizza-place", TestOrders.oneLine(25050));
        } finally {
            span.end();
        }
        String key = order.getId().toString();

        // payment servisi gibi davranan bir dinleyici
        List<ConsumerRecord<String, String>> received = new ArrayList<>();
        try (Consumer<String, String> consumer = consumerFactory.createConsumer("test-tracing", null)) {
            consumer.subscribe(List.of("payment.commands"));
            await().atMost(Duration.ofSeconds(15)).until(() -> {
                KafkaTestUtils.getRecords(consumer, Duration.ofMillis(500))
                        .forEach(r -> { if (key.equals(r.key())) received.add(r); });
                return !received.isEmpty();
            });
        }

        var header = received.getFirst().headers().lastHeader("traceparent");
        assertThat(header).isNotNull();
        assertThat(traceIdOf(new String(header.value(), StandardCharsets.UTF_8))).isEqualTo(span.context().traceId());
    }

    @Test
    void incomingMessage_traceContinuesIntoNextCommand() {
        Order order = orderService.place("oya", "pizza-place", TestOrders.oneLine(25050));
        String traceId = randomHex(16);

        // payment servisi "bloke edildi" der; mesajında kendi trace bağlamı var
        ProducerRecord<String, String> record = new ProducerRecord<>("payment.events", order.getId().toString(),
                """
                {"orderId":"%s"}""".formatted(order.getId()));
        record.headers().add("type", "PaymentAuthorized".getBytes(StandardCharsets.UTF_8));
        record.headers().add("traceparent",
                ("00-" + traceId + "-" + randomHex(8) + "-01").getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();

        // order'ın restorana yazdığı komut aynı trace'in devamı
        await().atMost(Duration.ofSeconds(15)).until(() -> outbox.findByAggregateId(order.getId()).stream()
                .anyMatch(e -> e.getType().equals("RequestRestaurantApproval")));
        assertThat(traceIdOf(outboxRow(order.getId(), "RequestRestaurantApproval").getTraceparent()))
                .isEqualTo(traceId);
    }

    private OutboxEvent outboxRow(UUID orderId, String type) {
        return outbox.findByAggregateId(orderId).stream()
                .filter(e -> e.getType().equals(type)).findFirst().orElseThrow();
    }

    // 00-<traceId>-<spanId>-<flags> → traceId
    private static String traceIdOf(String traceparent) {
        assertThat(traceparent).isNotNull();
        return traceparent.split("-")[1];
    }

    private static String randomHex(int bytes) {
        byte[] b = new byte[bytes];
        ThreadLocalRandom.current().nextBytes(b);
        return HexFormat.of().formatHex(b);
    }
}