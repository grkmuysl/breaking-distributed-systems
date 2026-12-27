package com.gorkemuysal.food.courier;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "courier.search.interval-ms=200")
class DeliveryCancelTest {

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired CourierRepository couriers;
    @Autowired DeliveryRepository deliveries;
    @Autowired Dispatcher dispatcher;

    @BeforeEach
    void startWithNoCouriers() {
        deliveries.deleteAll();
        couriers.deleteAll();
    }

    @Test
    void cancelledWhileSearching_noCourierAssignedLater() throws Exception {
        UUID orderId = UUID.randomUUID();
        send(orderId, "FindCourier");   // boşta kurye yok: aranıyor
        await().atMost(Duration.ofSeconds(15)).until(() -> !deliveries.findByOrderId(orderId).isEmpty());

        send(orderId, "CancelDelivery");
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(DeliveryStatus.CANCELLED));

        // Sonradan boşa çıkan kurye, iptal edilmiş siparişe atanmamalı
        Courier ali = couriers.save(new Courier("ali"));
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(couriers.findById(ali.getId()).orElseThrow().getStatus())
                        .isEqualTo(CourierStatus.AVAILABLE));
    }

    @Test
    void cancelledAfterAssignment_courierFreedAndTakesNextOrder() {
        Courier ali = couriers.save(new Courier("ali"));
        UUID orderId = UUID.randomUUID();
        send(orderId, "FindCourier");
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(DeliveryStatus.ASSIGNED));

        send(orderId, "CancelDelivery");
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(statusOf(orderId)).isEqualTo(DeliveryStatus.CANCELLED);
            Courier after = couriers.findById(ali.getId()).orElseThrow();
            assertThat(after.getStatus()).isEqualTo(CourierStatus.AVAILABLE);
            assertThat(after.getCurrentOrderId()).isNull();
        });

        // Serbest kalan kurye bir sonraki siparişi alabilmeli
        UUID next = UUID.randomUUID();
        send(next, "FindCourier");
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(couriers.findById(ali.getId()).orElseThrow().getCurrentOrderId()).isEqualTo(next));
    }

    @Test
    void cancelRacesWithAssignment_courierNeverStuckOnCancelledOrder() throws Exception {
        // Aynı anda: bir yanda kurye atanıyor, öbür yanda sipariş iptal ediliyor. Sıra her turda değişebilir.
        for (int round = 0; round < 20; round++) {
            couriers.save(new Courier("courier-" + round));
            UUID orderId = deliveries.save(new Delivery(UUID.randomUUID())).getOrderId();

            CyclicBarrier start = new CyclicBarrier(2);
            CompletableFuture<?> assign = CompletableFuture.runAsync(() -> awaitThen(start, () -> dispatcher.tryAssign(orderId)));
            CompletableFuture<?> cancel = CompletableFuture.runAsync(() -> awaitThen(start, () -> dispatcher.cancel(orderId)));
            CompletableFuture.allOf(assign, cancel).get();

            // Atanan kurye bu turda eklenen olmayabilir (önceki turdan boşa çıkan daha uzun bekliyor):
            // bu yüzden tek bir kuryeye değil, hepsine bakıyoruz
            assertThat(statusOf(orderId)).isEqualTo(DeliveryStatus.CANCELLED);
            assertThat(couriers.findAll()).allSatisfy(c -> {
                assertThat(c.getStatus()).isEqualTo(CourierStatus.AVAILABLE);
                assertThat(c.getCurrentOrderId()).isNull();
            });
        }
    }

    private DeliveryStatus statusOf(UUID orderId) {
        // Kayıt henüz yoksa AssertionError: await() bunu "tekrar dene" sayar (NoSuchElementException saymaz)
        return assertThat(deliveries.findByOrderId(orderId)).singleElement().actual().getStatus();
    }

    private static void awaitThen(CyclicBarrier barrier, Runnable action) {
        try {
            barrier.await();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        action.run();
    }

    private void send(UUID orderId, String type) {
        ProducerRecord<String, String> record = new ProducerRecord<>("courier.commands", orderId.toString(),
                """
                {"orderId":"%s"}""".formatted(orderId));
        record.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).join();
    }
}