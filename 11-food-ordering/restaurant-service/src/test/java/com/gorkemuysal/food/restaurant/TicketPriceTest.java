package com.gorkemuysal.food.restaurant;

import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Order'ın menü kopyası birkaç saniye geride olabilir. Restoran, fiyatı yeni değiştirdiyse
// eski fiyattan gelen siparişi kısa bir süre daha kabul eder; o süreden sonra eski fiyat geçersizdir.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "restaurant.price-grace=2s")
class TicketPriceTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired TicketRepository tickets;
    @Autowired OutboxEventRepository outbox;
    @Autowired MenuService menu;

    @Test
    void currentPrice_ticketWaitsForTheKitchen() {
        UUID pizza = UUID.randomUUID();
        menu.put(pizza, "pizza-place", "Margherita", 18000);

        UUID orderId = requestApproval(pizza, 18000);

        assertThat(ticketOf(orderId).getStatus()).isEqualTo(TicketStatus.WAITING);
        assertThat(ticketOf(orderId).getLines()).singleElement()
                .satisfies(line -> assertThat(line.unitPriceKurus()).isEqualTo(18000));
        assertThat(eventTypes(orderId)).isEmpty();
    }

    @Test
    void oldPrice_justChanged_stillHonored() {
        UUID pizza = UUID.randomUUID();
        menu.put(pizza, "pizza-place", "Margherita", 18000);
        menu.put(pizza, "pizza-place", "Margherita", 20000);

        // Müşteri 180 TL'yi gördü; fiyat az önce değişti, order'ın kopyası henüz güncellenmemişti
        UUID orderId = requestApproval(pizza, 18000);

        assertThat(ticketOf(orderId).getStatus()).isEqualTo(TicketStatus.WAITING);
    }

    @Test
    void oldPrice_afterGrace_rejected() throws InterruptedException {
        UUID pizza = UUID.randomUUID();
        menu.put(pizza, "pizza-place", "Margherita", 18000);
        menu.put(pizza, "pizza-place", "Margherita", 20000);
        Thread.sleep(2500);   // tolerans süresi (2 sn) doldu

        UUID orderId = requestApproval(pizza, 18000);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(ticketOf(orderId).getStatus()).isEqualTo(TicketStatus.REJECTED));
        assertThat(eventTypes(orderId)).containsExactly("RestaurantRejected");
    }

    @Test
    void priceNeverOnTheMenu_rejected() {
        UUID pizza = UUID.randomUUID();
        menu.put(pizza, "pizza-place", "Margherita", 18000);

        UUID orderId = requestApproval(pizza, 100);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(ticketOf(orderId).getStatus()).isEqualTo(TicketStatus.REJECTED));
        assertThat(eventTypes(orderId)).containsExactly("RestaurantRejected");
    }

    @Test
    void itemNotOnOurMenu_rejected() {
        UUID orderId = requestApproval(UUID.randomUUID(), 18000);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(ticketOf(orderId).getStatus()).isEqualTo(TicketStatus.REJECTED));
        assertThat(eventTypes(orderId)).containsExactly("RestaurantRejected");
    }

    // Order'ın göndereceği komutun aynısı; fiş açılana kadar bekler
    private UUID requestApproval(UUID itemId, long unitPriceKurus) {
        UUID orderId = UUID.randomUUID();
        ProducerRecord<String, String> record = new ProducerRecord<>("restaurant.commands", orderId.toString(), """
                {"orderId":"%s","restaurantId":"pizza-place","totalKurus":%d,
                 "lines":[{"itemId":"%s","name":"Margherita","unitPriceKurus":%d,"quantity":1}]}"""
                .formatted(orderId, unitPriceKurus, itemId, unitPriceKurus));
        record.headers().add("type", "RequestRestaurantApproval".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
        await().atMost(Duration.ofSeconds(15)).until(() -> !tickets.findByOrderId(orderId).isEmpty());
        return orderId;
    }

    private Ticket ticketOf(UUID orderId) {
        // Kayıt henüz yoksa AssertionError: await() bunu "tekrar dene" sayar (NoSuchElementException saymaz)
        return assertThat(tickets.findOneByOrderId(orderId)).get().actual();
    }

    private List<String> eventTypes(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(e -> e.getType()).toList();
    }
}