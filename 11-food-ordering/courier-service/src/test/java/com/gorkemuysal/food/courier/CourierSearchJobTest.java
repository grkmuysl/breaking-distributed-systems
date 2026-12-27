package com.gorkemuysal.food.courier;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "courier.search.interval-ms=200")
class CourierSearchJobTest {

    @Autowired CourierRepository couriers;
    @Autowired DeliveryRepository deliveries;
    @Autowired OutboxEventRepository outbox;

    @BeforeEach
    void startWithNoCouriers() {
        deliveries.deleteAll();
        couriers.deleteAll();
    }

    @Test
    void courierBecomesAvailableLater_searchingDeliveryGetsHim() {
        // Sipariş geldiğinde boşta kurye yoktu
        UUID orderId = deliveries.save(new Delivery(UUID.randomUUID())).getOrderId();

        // Biraz sonra bir kurye boşa çıkıyor
        couriers.save(new Courier("ali"));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(deliveries.findByOrderId(orderId).getFirst().getStatus())
                        .isEqualTo(DeliveryStatus.ASSIGNED));
        assertThat(eventTypes(orderId)).containsExactly("CourierAssigned");
    }

    @Test
    void oneCourierFreesUp_longestWaitingOrderGetsHim() throws Exception {
        UUID older = deliveries.save(new Delivery(UUID.randomUUID())).getOrderId();
        Thread.sleep(50);
        UUID newer = deliveries.save(new Delivery(UUID.randomUUID())).getOrderId();

        couriers.save(new Courier("ali"));

        // Sıra adaleti: en uzun süredir bekleyen sipariş kuryeyi alır, yeni gelen araya giremez
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(deliveries.findByOrderId(older).getFirst().getStatus())
                        .isEqualTo(DeliveryStatus.ASSIGNED));
        assertThat(deliveries.findByOrderId(newer).getFirst().getStatus()).isEqualTo(DeliveryStatus.SEARCHING);
    }

    private List<String> eventTypes(UUID orderId) {
        return outbox.findByAggregateId(orderId).stream().map(OutboxEvent::getType).toList();
    }
}