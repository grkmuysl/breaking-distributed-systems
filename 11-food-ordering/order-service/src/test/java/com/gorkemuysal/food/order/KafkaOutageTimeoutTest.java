package com.gorkemuysal.food.order;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Kaos 2: Kafka kapalıyken relay gönderimde takılı kalır.
// Beklenti: bu, siparişlerin zaman aşımı kontrolünü DURDURMAMALI.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "order.timeout.check-ms=200")
class KafkaOutageTimeoutTest {

    @Autowired KafkaContainer kafkaContainer;
    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired TransactionTemplate tx;

    @Test
    void kafkaDown_relayStuck_restaurantTimeoutStillCancelsOrder() {
        pauseKafka();
        try {
            // Sipariş verildi: outbox'ta gönderilmemiş bir zarf var, relay onu göndermeye çalışıp takılacak
            Order order = orderService.place("selin", "sleepy-kitchen", TestOrders.oneLine(25050));

            // Ödeme daha önce bloke edilmiş gibi: sipariş restoranı bekliyor, son tarih 1 sn sonra
            tx.executeWithoutResult(s ->
                    orders.startWaitingForRestaurant(order.getId(), Instant.now().plusSeconds(1)));

            // Kafka hâlâ kapalı. Restoranın süresi doldu: sipariş yine de iptal edilmeli.
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(orders.findById(order.getId()).orElseThrow().getStatus())
                            .isEqualTo(OrderStatus.CANCELLED));
        } finally {
            unpauseKafka();
        }
    }

    private void pauseKafka() {
        kafkaContainer.getDockerClient().pauseContainerCmd(kafkaContainer.getContainerId()).exec();
    }

    private void unpauseKafka() {
        kafkaContainer.getDockerClient().unpauseContainerCmd(kafkaContainer.getContainerId()).exec();
    }
}