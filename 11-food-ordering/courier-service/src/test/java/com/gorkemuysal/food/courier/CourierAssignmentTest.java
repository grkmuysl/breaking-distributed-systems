package com.gorkemuysal.food.courier;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class CourierAssignmentTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired CourierRepository couriers;
    @Autowired DeliveryRepository deliveries;
    @Autowired OutboxEventRepository outbox;
    @Autowired Dispatcher dispatcher;

    @BeforeEach
    void startWithNoCouriers() {
        // Her test kendi kuryelerini kurar; önceki testin boşta kalan kuryesi karışmasın
        deliveries.deleteAll();
        couriers.deleteAll();
    }

    @Test
    void findCourierDeliveredTwice_exactlyOneCourierAssigned() {
        couriers.save(new Courier("ali"));
        couriers.save(new Courier("ayse"));
        UUID orderId = UUID.randomUUID();

        // Kafka aynı komutu iki kez teslim ediyor
        sendFindCourier(orderId);
        sendFindCourier(orderId);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(deliveries.findByOrderId(orderId))
                        .singleElement()
                        .extracting(Delivery::getStatus)
                        .isEqualTo(DeliveryStatus.ASSIGNED));

        // İkinci kopya ikinci bir kuryeyi meşgul etmemeli, ikinci bir olay da üretmemeli
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(deliveries.findByOrderId(orderId)).hasSize(1);
            assertThat(couriers.findAll()).filteredOn(c -> c.getStatus() == CourierStatus.BUSY).hasSize(1);
            assertThat(eventTypes(orderId)).containsExactly("CourierAssigned");
        });
    }

    @Test
    void noCourierAvailable_deliveryKeepsSearching() {
        UUID orderId = UUID.randomUUID();

        sendFindCourier(orderId);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(deliveries.findByOrderId(orderId))
                        .singleElement()
                        .extracting(Delivery::getStatus)
                        .isEqualTo(DeliveryStatus.SEARCHING));
        assertThat(eventTypes(orderId)).isEmpty();
    }

    @Test
    void oneCourier_twoOrdersAtTheSameMoment_onlyOneGetsHim() throws Exception {
        Courier ali = couriers.save(new Courier("ali"));
        UUID first = deliveries.save(new Delivery(UUID.randomUUID())).getOrderId();
        UUID second = deliveries.save(new Delivery(UUID.randomUUID())).getOrderId();

        // İki atama aynı anda başlasın
        CyclicBarrier start = new CyclicBarrier(2);
        CompletableFuture<Boolean> a = CompletableFuture.supplyAsync(() -> awaitThen(start, () -> dispatcher.tryAssign(first)));
        CompletableFuture<Boolean> b = CompletableFuture.supplyAsync(() -> awaitThen(start, () -> dispatcher.tryAssign(second)));

        assertThat(List.of(a.get(), b.get())).containsExactlyInAnyOrder(true, false);

        Courier after = couriers.findById(ali.getId()).orElseThrow();
        assertThat(after.getStatus()).isEqualTo(CourierStatus.BUSY);
        assertThat(after.getCurrentOrderId()).isIn(first, second);

        // Kurye kimdeyse yalnızca o sipariş ASSIGNED; diğeri aramaya devam ediyor
        UUID winner = after.getCurrentOrderId();
        UUID loser = winner.equals(first) ? second : first;
        assertThat(deliveries.findByOrderId(winner).getFirst().getStatus()).isEqualTo(DeliveryStatus.ASSIGNED);
        assertThat(deliveries.findByOrderId(loser).getFirst().getStatus()).isEqualTo(DeliveryStatus.SEARCHING);
        assertThat(eventTypes(winner)).containsExactly("CourierAssigned");
        assertThat(eventTypes(loser)).isEmpty();
    }

    private static <T> T awaitThen(CyclicBarrier barrier, java.util.function.Supplier<T> action) {
        try {
            barrier.await();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return action.get();
    }

    private void sendFindCourier(UUID orderId) {
        ProducerRecord<String, String> record = new ProducerRecord<>("courier.commands", orderId.toString(),
                """
                {"orderId":"%s"}""".formatted(orderId));
        record.headers().add("type", "FindCourier".getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }

    private List<String> eventTypes(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(OutboxEvent::getType).toList();
    }
}