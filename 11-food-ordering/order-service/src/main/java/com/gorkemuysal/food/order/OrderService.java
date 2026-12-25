package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.Outbox;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final Outbox outbox;

    public OrderService(OrderRepository orders, Outbox outbox) {
        this.orders = orders;
        this.outbox = outbox;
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
        boolean moved = orders.transition(orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.AWAITING_RESTAURANT) == 1;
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

    public void onPaymentFailed(UUID orderId) {
        // Ödeme sonucu öğrenilemedi, payment vazgeçti ve olası blokeyi kendisi kaldırıyor.
        // Restoran hiç haberdar olmadan sipariş iptal.
        if (orders.transition(orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.CANCELLED) == 0) {
            log.info("order {} no longer waiting for payment, failure ignored", orderId);
        }
    }
}