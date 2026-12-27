package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

// Order, müşterinin göreceği her durum değişikliğini order.events'e yazar.
// Bildirim servisi yalnızca bunları dinleyecek: sipariş hakkındaki doğrunun sahibi order.
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class OrderEventsTest {

    @Autowired OrderService orderService;
    @Autowired OutboxEventRepository outbox;
    @Autowired JsonMapper json;

    @Test
    void happyPath_customerToldAtEachStep_inOrder() {
        UUID orderId = orderService.place("lale", "pizza-place", TestOrders.oneLine(25050)).getId();
        orderService.onPaymentAuthorized(orderId);
        orderService.onRestaurantAccepted(orderId);
        orderService.onCourierAssigned(orderId);
        orderService.onDelivered(orderId);

        assertThat(orderEvents(orderId)).extracting(OutboxEvent::getType)
                .containsExactly("OrderAccepted", "OrderCourierAssigned", "OrderDelivered");
        // Bildirim servisi kime yazacağını order'a sormak zorunda kalmasın: müşteri olayın içinde
        assertThat(orderEvents(orderId)).allSatisfy(e ->
                assertThat(payload(e).get("customerId").asString()).isEqualTo("lale"));
    }

    @Test
    void restaurantRejects_customerToldWhy() {
        UUID orderId = orderService.place("mert", "pizza-place", TestOrders.oneLine(25050)).getId();
        orderService.onPaymentAuthorized(orderId);
        orderService.onRestaurantRejected(orderId);

        assertThat(orderEvents(orderId)).extracting(OutboxEvent::getType).containsExactly("OrderCancelled");
        assertThat(payload(orderEvents(orderId).getFirst()).get("reason").asString())
                .isEqualTo("RESTAURANT_REJECTED");
    }

    @Test
    void lateRestaurantAcceptance_afterCancellation_customerNotToldAccepted() {
        UUID orderId = orderService.place("nil", "pizza-place", TestOrders.oneLine(25050)).getId();
        orderService.onPaymentAuthorized(orderId);
        orderService.onRestaurantTimeout(orderId);    // süre doldu, iptal
        orderService.onRestaurantAccepted(orderId);   // restoranın kabulü geç geldi

        // Restoranın olayını doğrudan dinleseydik müşteriye "kabul edildi" giderdi; order bunu yok sayıyor
        assertThat(orderEvents(orderId)).extracting(OutboxEvent::getType).containsExactly("OrderCancelled");
        assertThat(payload(orderEvents(orderId).getFirst()).get("reason").asString())
                .isEqualTo("RESTAURANT_TIMEOUT");
    }

    @Test
    void paymentDeclined_customerToldWhy() {
        UUID orderId = orderService.place("oya", "pizza-place", TestOrders.oneLine(25050)).getId();
        orderService.onPaymentDeclined(orderId);

        assertThat(orderEvents(orderId)).extracting(OutboxEvent::getType).containsExactly("OrderCancelled");
        assertThat(payload(orderEvents(orderId).getFirst()).get("reason").asString())
                .isEqualTo("PAYMENT_DECLINED");
    }

    @Test
    void sameStepTwice_customerToldOnce() {
        UUID orderId = orderService.place("pelin", "pizza-place", TestOrders.oneLine(25050)).getId();
        orderService.onPaymentAuthorized(orderId);
        orderService.onRestaurantAccepted(orderId);
        orderService.onRestaurantAccepted(orderId);

        assertThat(orderEvents(orderId)).extracting(OutboxEvent::getType).containsExactly("OrderAccepted");
    }

    // order.events'e yazılanlar, yazılış sırasıyla
    private List<OutboxEvent> orderEvents(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream()
                .filter(e -> e.getTopic().equals("order.events"))
                .sorted((a, b) -> a.getCreatedAt().compareTo(b.getCreatedAt()))
                .toList();
    }

    private JsonNode payload(OutboxEvent event) {
        return json.readTree(event.getPayload());
    }
}