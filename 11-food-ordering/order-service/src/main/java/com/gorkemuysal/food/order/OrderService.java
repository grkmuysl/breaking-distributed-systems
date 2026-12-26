package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.Outbox;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final Outbox outbox;
    private final Duration restaurantTimeout;

    public OrderService(OrderRepository orders, Outbox outbox,
                        @Value("${order.restaurant.timeout:5m}") Duration restaurantTimeout) {
        this.orders = orders;
        this.outbox = outbox;
        this.restaurantTimeout = restaurantTimeout;
    }

    // Sipariş ve "bloke et" komutu AYNI işlemde yazılır: ya ikisi birden kalıcı olur ya hiçbiri.
    @Transactional
    public Order place(String customerId, String restaurantId, long totalKurus) {
        Order order = orders.save(new Order(customerId, restaurantId, totalKurus));
        outbox.add("payment.commands", order.getId(),
                new AuthorizePayment(order.getId(), customerId, totalKurus));
        return order;
    }

    @Transactional
    public void onPaymentAuthorized(UUID orderId) {
        // Restoranı beklemeye başla; saat de şimdi başlıyor
        boolean moved = orders.startWaitingForRestaurant(orderId, Instant.now().plus(restaurantTimeout)) == 1;
        Order order = orders.findById(orderId).orElseThrow();

        if (moved) {
            outbox.add("restaurant.commands", orderId,
                    new RequestRestaurantApproval(orderId, order.getRestaurantId(), order.getTotalKurus()));
        } else if (order.getStatus() == OrderStatus.CANCELLED) {
            // Para, sipariş iptal edildikten sonra bloke edildi: telafi et.
            log.info("order {} already cancelled, releasing late payment hold", orderId);
            outbox.add("payment.commands", orderId, new ReleasePayment(orderId));
        }
    }

    @Transactional
    public void onPaymentDeclined(UUID orderId) {
        // Kart reddedildi: restoran hiç haberdar olmadan sipariş iptal. Bloke yok, telafi edilecek bir şey yok.
        if (orders.transition(orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.CANCELLED) == 0) {
            log.info("order {} no longer waiting for payment, decline ignored", orderId);
        }
    }

    @Transactional
    public void onPaymentFailed(UUID orderId) {
        // Ödeme sonucu öğrenilemedi, payment vazgeçti ve olası blokeyi kendisi kaldırıyor.
        // Restoran hiç haberdar olmadan sipariş iptal.
        if (orders.transition(orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.CANCELLED) == 0) {
            log.info("order {} no longer waiting for payment, failure ignored", orderId);
        }
    }

    @Transactional
    public void onRestaurantRejected(UUID orderId) {
        // İptal ve "blokeyi kaldır" komutu AYNI işlemde: biri yazılıp diğeri kaybolamaz.
        if (orders.transition(orderId, OrderStatus.AWAITING_RESTAURANT, OrderStatus.CANCELLED) == 1) {
            outbox.add("payment.commands", orderId, new ReleasePayment(orderId));
        } else {
            log.info("order {} no longer waiting for restaurant, rejection ignored", orderId);
        }
    }

    @Transactional
    public void onRestaurantAccepted(UUID orderId) {
        // Kabul ve "tahsil et" komutu AYNI işlemde. Bundan sonra sipariş iptal edilemez.
        if (orders.transition(orderId, OrderStatus.AWAITING_RESTAURANT, OrderStatus.ACCEPTED) == 1) {
            outbox.add("payment.commands", orderId, new CapturePayment(orderId));
        } else {
            log.info("order {} no longer waiting for restaurant, acceptance ignored", orderId);
        }
    }

    // OrderTimeoutJob çağırır: restoran süresinde cevap vermedi.
    @Transactional
    public void onRestaurantTimeout(UUID orderId) {
        // Şartlı geçiş: restoranın cevabı son anda geldiyse (kabul ya da ret) zaman aşımı hiçbir şey yapmaz.
        if (orders.transition(orderId, OrderStatus.AWAITING_RESTAURANT, OrderStatus.CANCELLED) == 1) {
            // İptal ve iki telafi komutu AYNI işlemde
            outbox.add("payment.commands", orderId, new ReleasePayment(orderId));
            outbox.add("restaurant.commands", orderId, new CancelTicket(orderId));
            log.info("order {} cancelled: restaurant did not answer in {}", orderId, restaurantTimeout);
        }
    }
}