package com.gorkemuysal.food.courier;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DeliveryCompleteTest {

    @LocalServerPort int port;
    @Autowired CourierRepository couriers;
    @Autowired DeliveryRepository deliveries;
    @Autowired OutboxEventRepository outbox;
    @Autowired Dispatcher dispatcher;

    @BeforeEach
    void startWithNoCouriers() {
        deliveries.deleteAll();
        couriers.deleteAll();
    }

    @Test
    void assignedCourierDelivers_deliveryDone_courierFree_orderTold() {
        Courier ali = couriers.save(new Courier("ali"));
        UUID orderId = assignedOrder();

        assertThat(deliver(ali.getId(), orderId)).isEqualTo(200);

        assertThat(statusOf(orderId)).isEqualTo(DeliveryStatus.DELIVERED);
        Courier after = couriers.findById(ali.getId()).orElseThrow();
        assertThat(after.getStatus()).isEqualTo(CourierStatus.AVAILABLE);
        assertThat(after.getCurrentOrderId()).isNull();
        assertThat(eventTypes(orderId)).containsExactlyInAnyOrder("CourierAssigned", "DeliveryCompleted");
    }

    @Test
    void deliverTwice_secondIsHarmless_andOnlyOneEvent() {
        Courier ali = couriers.save(new Courier("ali"));
        UUID orderId = assignedOrder();

        assertThat(deliver(ali.getId(), orderId)).isEqualTo(200);
        // Uygulama ağ kopunca tekrar gönderdi: aynı sonuç, ikinci olay yok
        assertThat(deliver(ali.getId(), orderId)).isEqualTo(200);

        assertThat(eventTypes(orderId)).containsExactlyInAnyOrder("CourierAssigned", "DeliveryCompleted");
    }

    @Test
    void anotherCourier_cannotDeliver() {
        couriers.save(new Courier("ali"));
        UUID orderId = assignedOrder();

        assertThat(deliver(UUID.randomUUID(), orderId)).isEqualTo(409);

        assertThat(statusOf(orderId)).isEqualTo(DeliveryStatus.ASSIGNED);
    }

    @Test
    void cancelledDelivery_cannotBeDelivered() {
        Courier ali = couriers.save(new Courier("ali"));
        UUID orderId = assignedOrder();
        dispatcher.cancel(orderId);

        assertThat(deliver(ali.getId(), orderId)).isEqualTo(409);

        assertThat(statusOf(orderId)).isEqualTo(DeliveryStatus.CANCELLED);
        assertThat(eventTypes(orderId)).doesNotContain("DeliveryCompleted");
    }

    @Test
    void lateCancelAfterDelivery_changesNothing() {
        Courier ali = couriers.save(new Courier("ali"));
        UUID first = assignedOrder();
        assertThat(deliver(ali.getId(), first)).isEqualTo(200);
        UUID next = assignedOrder();   // ali boşa çıktı, sıradaki siparişi aldı

        dispatcher.cancel(first);      // ilk sipariş için gecikmiş iptal

        // Teslim edilmiş yemek geri alınamaz; ali'nin yeni işi de bozulmaz
        assertThat(statusOf(first)).isEqualTo(DeliveryStatus.DELIVERED);
        assertThat(couriers.findById(ali.getId()).orElseThrow().getCurrentOrderId()).isEqualTo(next);
    }

    @Test
    void unknownDelivery_notFound() {
        assertThat(deliver(UUID.randomUUID(), UUID.randomUUID())).isEqualTo(404);
    }

    @Test
    void deliverRacesWithCancel_oneOutcome_courierNeverStuck() throws Exception {
        for (int round = 0; round < 20; round++) {
            couriers.save(new Courier("courier-" + round));
            UUID orderId = assignedOrder();
            // Atanan kurye her zaman bu turda eklenen değil: önceki turda boşa çıkan, daha uzun beklediği için önde
            UUID courierId = deliveries.findByOrderId(orderId).getFirst().getCourierId();

            CyclicBarrier start = new CyclicBarrier(2);
            // İki taraf da doğrudan çağrılıyor: biri HTTP'den geçip geç kalırsa hep aynı sıra yaşanır
            CompletableFuture<Dispatcher.Outcome> delivered = CompletableFuture.supplyAsync(() -> {
                awaitBarrier(start);
                return dispatcher.complete(orderId, courierId);
            });
            CompletableFuture<Void> cancelled = CompletableFuture.runAsync(() -> {
                awaitBarrier(start);
                dispatcher.cancel(orderId);
            });
            CompletableFuture.allOf(delivered, cancelled).get();

            // Hangisi önce kilidi aldıysa o kazanır; diğeri sonucu görür ve bir şey bozmaz
            if (statusOf(orderId) == DeliveryStatus.DELIVERED) {
                assertThat(delivered.get()).isEqualTo(Dispatcher.Outcome.COMPLETED);
                assertThat(eventTypes(orderId)).contains("DeliveryCompleted");
            } else {
                assertThat(statusOf(orderId)).isEqualTo(DeliveryStatus.CANCELLED);
                assertThat(delivered.get()).isEqualTo(Dispatcher.Outcome.CONFLICT);
                assertThat(eventTypes(orderId)).doesNotContain("DeliveryCompleted");
            }
            Courier after = couriers.findById(courierId).orElseThrow();
            assertThat(after.getStatus()).isEqualTo(CourierStatus.AVAILABLE);
            assertThat(after.getCurrentOrderId()).isNull();
        }
    }

    // Bir teslimat kaydı aç ve boştaki kuryeyi ata
    private UUID assignedOrder() {
        UUID orderId = deliveries.save(new Delivery(UUID.randomUUID())).getOrderId();
        assertThat(dispatcher.tryAssign(orderId)).isTrue();
        return orderId;
    }

    // HTTP durum kodunu döner; 4xx'te istisna fırlatmasın diye exchange kullanıyoruz
    private int deliver(UUID courierId, UUID orderId) {
        return RestClient.create("http://localhost:" + port)
                .post().uri("/couriers/{courierId}/deliveries/{orderId}/delivered", courierId, orderId)
                .exchange((request, response) -> response.getStatusCode().value());
    }

    private DeliveryStatus statusOf(UUID orderId) {
        return deliveries.findByOrderId(orderId).getFirst().getStatus();
    }

    private List<String> eventTypes(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(OutboxEvent::getType).toList();
    }

    private static void awaitBarrier(CyclicBarrier barrier) {
        try {
            barrier.await();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}