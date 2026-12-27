package com.gorkemuysal.food.restaurant;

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

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class TicketTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired TicketRepository tickets;
    @Autowired MenuService menu;

    @Test
    void approvalRequest_createsOneWaitingTicket_evenIfDeliveredTwice() {
        UUID orderId = UUID.randomUUID();
        UUID pizza = UUID.randomUUID();
        menu.put(pizza, "pizza-place", "Margherita", 25050);
        String payload = """
                {"orderId":"%s","restaurantId":"pizza-place","totalKurus":25050,
                 "lines":[{"itemId":"%s","name":"Margherita","unitPriceKurus":25050,"quantity":1}]}"""
                .formatted(orderId, pizza);

        // Kafka aynı komutu iki kez teslim edebilir (en az bir kez teslim)
        send(orderId, payload);
        send(orderId, payload);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(tickets.findByOrderId(orderId)).hasSize(1));

        // İkinci kopya ikinci bir fiş açmamalı
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                assertThat(tickets.findByOrderId(orderId))
                        .singleElement()
                        .satisfies(ticket -> {
                            assertThat(ticket.getStatus()).isEqualTo(TicketStatus.WAITING);
                            assertThat(ticket.getRestaurantId()).isEqualTo("pizza-place");
                            assertThat(ticket.getTotalKurus()).isEqualTo(25050);
                            assertThat(ticket.getLines()).singleElement()
                                    .satisfies(line -> assertThat(line.name()).isEqualTo("Margherita"));
                        }));
    }

    private void send(UUID orderId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>("restaurant.commands", orderId.toString(), payload);
        record.headers().add("type", "RequestRestaurantApproval".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}