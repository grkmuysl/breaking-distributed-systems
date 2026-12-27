package com.gorkemuysal.food.restaurant;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.client.RestClient;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TicketCancelTest {

    @LocalServerPort int port;
    @Autowired TicketRepository tickets;
    @Autowired OutboxEventRepository outbox;
    @Autowired KafkaTemplate<String, String> kafka;

    record Answer(int code, Map<?, ?> body) {}

    @Test
    void cancelWhileWaiting_tabletSeesCancelledWhenAccepting() {
        UUID orderId = openTicket();

        sendCancelTicket(orderId);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(TicketStatus.CANCELLED));

        // Garson süre dolduktan sonra "kabul"e basıyor: reddedilir ve nedenini görür
        Answer answer = decide(orderId, "accept");
        assertThat(answer.code()).isEqualTo(409);
        assertThat(answer.body().get("status")).isEqualTo("CANCELLED");

        assertThat(statusOf(orderId)).isEqualTo(TicketStatus.CANCELLED);
        assertThat(eventTypes(orderId)).isEmpty();   // order'a hiçbir olay gitmez: iptal kararı zaten onun
    }

    @Test
    void cancelAfterAccept_orderWins_ticketCancelled() {
        UUID orderId = openTicket();
        // Garson 4:59'da kabul etti; order bunu duymadan 5:00'te iptal etti
        assertThat(decide(orderId, "accept").code()).isEqualTo(200);

        sendCancelTicket(orderId);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(TicketStatus.CANCELLED));

        // Kabul olayı yine de gitmişti (order onu yok sayacak); iptal yeni bir olay üretmez
        assertThat(eventTypes(orderId)).containsExactly("RestaurantAccepted");
    }

    private UUID openTicket() {
        UUID orderId = UUID.randomUUID();
        tickets.save(new Ticket(orderId, "pizza-place",
                List.of(new TicketLine(UUID.randomUUID(), "Margherita", 25050, 1))));
        return orderId;
    }

    private void sendCancelTicket(UUID orderId) {
        ProducerRecord<String, String> record = new ProducerRecord<>("restaurant.commands", orderId.toString(),
                """
                {"orderId":"%s"}""".formatted(orderId));
        record.headers().add("type", "CancelTicket".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }

    private Answer decide(UUID orderId, String decision) {
        return RestClient.create("http://localhost:" + port)
                .post().uri("/tickets/{orderId}/{decision}", orderId, decision)
                .exchange((request, response) ->
                        new Answer(response.getStatusCode().value(), response.bodyTo(Map.class)));
    }

    private TicketStatus statusOf(UUID orderId) {
        // Kayıt henüz yoksa AssertionError: await() bunu "tekrar dene" sayar (NoSuchElementException saymaz)
        return assertThat(tickets.findByOrderId(orderId)).singleElement().actual().getStatus();
    }

    private List<String> eventTypes(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(OutboxEvent::getType).toList();
    }
}