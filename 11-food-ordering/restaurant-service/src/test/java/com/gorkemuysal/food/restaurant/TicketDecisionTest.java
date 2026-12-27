package com.gorkemuysal.food.restaurant;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TicketDecisionTest {

    @LocalServerPort int port;
    @Autowired TicketRepository tickets;
    @Autowired OutboxEventRepository outbox;

    @Test
    void accept_ticketAccepted_andOrderIsTold() {
        UUID orderId = openTicket();

        assertThat(decide(orderId, "accept")).isEqualTo(200);

        assertThat(statusOf(orderId)).isEqualTo(TicketStatus.ACCEPTED);
        assertThat(eventTypes(orderId)).containsExactly("RestaurantAccepted");
    }

    @Test
    void acceptTwice_secondIsHarmless_andOnlyOneEvent() {
        UUID orderId = openTicket();

        assertThat(decide(orderId, "accept")).isEqualTo(200);
        // Çift tıklama ya da ağ kopunca tabletin tekrar göndermesi: aynı karar, sorun yok
        assertThat(decide(orderId, "accept")).isEqualTo(200);

        assertThat(eventTypes(orderId)).containsExactly("RestaurantAccepted");
    }

    @Test
    void rejectAfterAccept_isRefused_andDecisionStands() {
        UUID orderId = openTicket();

        assertThat(decide(orderId, "accept")).isEqualTo(200);
        // Kabul geri alınamaz: farklı bir karar 409 Conflict ile reddedilir
        assertThat(decide(orderId, "reject")).isEqualTo(409);

        assertThat(statusOf(orderId)).isEqualTo(TicketStatus.ACCEPTED);
        assertThat(eventTypes(orderId)).containsExactly("RestaurantAccepted");
    }

    @Test
    void tabletsRaceWithDifferentAnswers_exactlyOneDecisionWins() {
        UUID orderId = openTicket();

        // 8 tablet aynı anda: yarısı kabul, yarısı ret
        List<CompletableFuture<Integer>> calls = IntStream.range(0, 8)
                .mapToObj(i -> CompletableFuture.supplyAsync(() -> decide(orderId, i % 2 == 0 ? "accept" : "reject")))
                .toList();
        List<Integer> codes = calls.stream().map(CompletableFuture::join).toList();

        TicketStatus winner = statusOf(orderId);
        String expectedEvent = winner == TicketStatus.ACCEPTED ? "RestaurantAccepted" : "RestaurantRejected";

        assertThat(winner).isIn(TicketStatus.ACCEPTED, TicketStatus.REJECTED);
        assertThat(eventTypes(orderId)).containsExactly(expectedEvent);   // order'a tek olay
        assertThat(codes).containsOnly(200, 409);
        assertThat(codes).filteredOn(code -> code == 200).hasSize(4);    // kazananla aynı kararı verenler
        assertThat(codes).filteredOn(code -> code == 409).hasSize(4);    // diğerleri
    }

    @Test
    void unknownTicket_notFound() {
        assertThat(decide(UUID.randomUUID(), "accept")).isEqualTo(404);
    }

    private UUID openTicket() {
        UUID orderId = UUID.randomUUID();
        tickets.save(new Ticket(orderId, "pizza-place",
                List.of(new TicketLine(UUID.randomUUID(), "Margherita", 25050, 1))));
        return orderId;
    }

    // HTTP durum kodunu döner; 4xx'te istisna fırlatmasın diye exchange kullanıyoruz
    private int decide(UUID orderId, String decision) {
        return RestClient.create("http://localhost:" + port)
                .post().uri("/tickets/{orderId}/{decision}", orderId, decision)
                .exchange((request, response) -> response.getStatusCode().value());
    }

    private TicketStatus statusOf(UUID orderId) {
        return tickets.findByOrderId(orderId).getFirst().getStatus();
    }

    private List<String> eventTypes(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(OutboxEvent::getType).toList();
    }
}