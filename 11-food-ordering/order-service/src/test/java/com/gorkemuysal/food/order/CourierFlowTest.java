package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import com.gorkemuysal.food.messaging.ProcessedMessageRepository;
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

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = {"order.courier.timeout=3s", "order.timeout.check-ms=200"})
class CourierFlowTest {

    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired OutboxEventRepository outbox;
    @Autowired ProcessedMessageRepository inbox;
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void courierFoundInTime_orderMovesOn() {
        UUID orderId = acceptedOrder("hasan");

        publish("courier.events", "CourierAssigned", orderId, """
                {"orderId":"%s","courierId":"%s"}""".formatted(orderId, UUID.randomUUID()));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.COURIER_ASSIGNED));

        // Süre geçse bile kuryesi bulunmuş sipariş iptal edilmez
        await().during(Duration.ofSeconds(4)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.COURIER_ASSIGNED));
    }

    @Test
    void noCourierInTime_orderCancelled_everyoneTold_lateCourierIgnored() {
        UUID orderId = acceptedOrder("irem");

        // Kurye bulunamıyor: süre dolunca sipariş iptal
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.CANCELLED));

        // Üç telafi komutu: ödemeye "iade et", restorana "fişi iptal et", kuryeye "aramayı bırak"
        assertThat(typesInOutbox(orderId)).contains("RefundPayment", "CancelTicket", "CancelDelivery");

        // Kurye son anda bulundu ama sipariş artık iptal: geri dönüş yok
        publish("courier.events", "CourierAssigned", orderId, """
                {"orderId":"%s","courierId":"%s"}""".formatted(orderId, UUID.randomUUID()));
        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("CourierAssigned:" + orderId));
        assertThat(statusOf(orderId)).isEqualTo(OrderStatus.CANCELLED);
    }
    @Test
    void courierDelivers_orderDelivered() {
        UUID orderId = acceptedOrder("jale");
        publish("courier.events", "CourierAssigned", orderId, """
                {"orderId":"%s","courierId":"%s"}""".formatted(orderId, UUID.randomUUID()));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.COURIER_ASSIGNED));

        publish("courier.events", "DeliveryCompleted", orderId, """
                {"orderId":"%s","courierId":"%s"}""".formatted(orderId, UUID.randomUUID()));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.DELIVERED));
    }

    @Test
    void deliveredAfterCancellation_orderStaysCancelled_nothingNewSent() {
        UUID orderId = acceptedOrder("kaan");
        // Kurye bulunamadı, sipariş iptal edildi ve telafi komutları yazıldı
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.CANCELLED));
        List<String> before = typesInOutbox(orderId);

        // Kurye servisi o sırada erişilemezdi: iptali görmeden kurye atandı ve yemek teslim edildi
        publish("courier.events", "DeliveryCompleted", orderId, """
                {"orderId":"%s","courierId":"%s"}""".formatted(orderId, UUID.randomUUID()));
        await().atMost(Duration.ofSeconds(15)).until(() -> inbox.existsById("DeliveryCompleted:" + orderId));

        // İptal geri alınmaz, yeni komut da yazılmaz: bu durum insana bırakılır
        assertThat(statusOf(orderId)).isEqualTo(OrderStatus.CANCELLED);
        assertThat(typesInOutbox(orderId)).containsExactlyInAnyOrderElementsOf(before);
    }


    // Siparişi gerçek yoldan ACCEPTED durumuna getir: ödeme bloke edildi, restoran kabul etti
    private UUID acceptedOrder(String customerId) {
        UUID orderId = orderService.place(customerId, "pizza-place", TestOrders.oneLine(25050)).getId();
        publish("payment.events", "PaymentAuthorized", orderId, """
                {"orderId":"%s","paymentId":"%s"}""".formatted(orderId, UUID.randomUUID()));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.AWAITING_RESTAURANT));
        publish("restaurant.events", "RestaurantAccepted", orderId, """
                {"orderId":"%s"}""".formatted(orderId));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isIn(OrderStatus.ACCEPTED, OrderStatus.COURIER_ASSIGNED,
                        OrderStatus.CANCELLED));
        return orderId;
    }

    private OrderStatus statusOf(UUID orderId) {
        return orders.findById(orderId).orElseThrow().getStatus();
    }

    private List<String> typesInOutbox(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(OutboxEvent::getType).toList();
    }

    private void publish(String topic, String type, UUID orderId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, orderId.toString(), payload);
        record.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}