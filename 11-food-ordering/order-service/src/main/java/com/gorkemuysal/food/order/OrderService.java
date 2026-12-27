package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.Outbox;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import com.gorkemuysal.food.order.OrderEvents.*;
import com.gorkemuysal.food.messaging.TraceContexts;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final Outbox outbox;
    private final Duration restaurantTimeout;
    private final Duration courierTimeout;
    private final TraceContexts traces;

    public OrderService(OrderRepository orders, Outbox outbox, TraceContexts traces,
                        @Value("${order.restaurant.timeout:5m}") Duration restaurantTimeout,
                        @Value("${order.courier.timeout:30m}") Duration courierTimeout) {
        this.orders = orders;
        this.outbox = outbox;
        this.traces = traces;
        this.restaurantTimeout = restaurantTimeout;
        this.courierTimeout = courierTimeout;
    }

    // Anahtarsız sipariş: tekrar denenmeyen iç çağrılar (testler) için
    @Transactional
    public Order place(String customerId, String restaurantId, List<OrderLine> lines) {
        return place(customerId, restaurantId, lines, null, null);
    }

    // Sipariş ve "bloke et" komutu AYNI işlemde yazılır: ya ikisi birden kalıcı olur ya hiçbiri.
    // saveAndFlush: aynı anahtarla yazılmış bir sipariş varsa benzersizlik ihlali işlem bitmeden, burada
    // DataIntegrityViolationException olarak çıksın; çağıran onu yakalayıp ilk siparişi dönebilsin.
    @Transactional
    public Order place(String customerId, String restaurantId, List<OrderLine> lines,
                       String idempotencyKey, String requestFingerprint) {
        Order order = orders.saveAndFlush(
                new Order(customerId, restaurantId, lines, idempotencyKey, requestFingerprint, traces.current()));
        outbox.add("payment.commands", order.getId(),
                new AuthorizePayment(order.getId(), customerId, order.getTotalKurus()));
        return order;
    }

    @Transactional
    public void onPaymentAuthorized(UUID orderId) {
        // Restoranı beklemeye başla; saat de şimdi başlıyor
        boolean moved = orders.startWaitingForRestaurant(orderId, Instant.now().plus(restaurantTimeout)) == 1;
        Order order = orders.findById(orderId).orElseThrow();

        if (moved) {
            outbox.add("restaurant.commands", orderId,
                    new RequestRestaurantApproval(orderId, order.getRestaurantId(), order.getTotalKurus(),
                            order.getLines()));
        } else if (order.getStatus() == OrderStatus.CANCELLED) {
            // Para, sipariş iptal edildikten sonra bloke edildi: telafi et.
            log.info("order {} already cancelled, releasing late payment hold", orderId);
            outbox.add("payment.commands", orderId, new ReleasePayment(orderId));
        }
    }

    @Transactional
    public void onPaymentDeclined(UUID orderId) {
        if (orders.transition(orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.CANCELLED) == 1) {
            announceCancelled(orderId, CancelReason.PAYMENT_DECLINED);
        } else {
            log.info("order {} no longer waiting for payment, decline ignored", orderId);
        }
    }

    @Transactional
    public void onPaymentFailed(UUID orderId) {
        // Ödeme sonucu öğrenilemedi, payment vazgeçti ve olası blokeyi kendisi kaldırıyor.
        // Restoran hiç haberdar olmadan sipariş iptal.
        if (orders.transition(orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.CANCELLED) == 1) {
            announceCancelled(orderId, CancelReason.PAYMENT_FAILED);
        } else {
            log.info("order {} no longer waiting for payment, failure ignored", orderId);
        }
    }

    @Transactional
    public void onRestaurantRejected(UUID orderId) {
        // İptal ve "blokeyi kaldır" komutu AYNI işlemde: biri yazılıp diğeri kaybolamaz.
        if (orders.transition(orderId, OrderStatus.AWAITING_RESTAURANT, OrderStatus.CANCELLED) == 1) {
            outbox.add("payment.commands", orderId, new ReleasePayment(orderId));
            announceCancelled(orderId, CancelReason.RESTAURANT_REJECTED);
        } else {
            log.info("order {} no longer waiting for restaurant, rejection ignored", orderId);
        }
    }

    @Transactional
    public void onRestaurantAccepted(UUID orderId) {
        // Kabul, "tahsil et" ve "kurye bul" AYNI işlemde. Kurye saati de şimdi başlıyor.
        // Bundan sonra müşteri iptal edemez; yalnızca kurye bulunamazsa sistem iptal eder.
        if (orders.startWaitingForCourier(orderId, Instant.now().plus(courierTimeout)) == 1) {
            outbox.add("payment.commands", orderId, new CapturePayment(orderId));
            outbox.add("courier.commands", orderId, new FindCourier(orderId));
            outbox.add("order.events", orderId, new OrderAccepted(orderId, customerOf(orderId)));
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
            announceCancelled(orderId, CancelReason.RESTAURANT_TIMEOUT);
            log.info("order {} cancelled: restaurant did not answer in {}", orderId, restaurantTimeout);
        }
    }

    @Transactional
    public void onCourierAssigned(UUID orderId) {
        // Şartlı geçiş: sipariş bu arada kurye bulunamadığı için iptal edildiyse kurye geri dönmez.
        // (İptal anında kurye servisine CancelDelivery zaten gönderildi; kuryeyi o serbest bırakacak.)
        if (orders.transition(orderId, OrderStatus.ACCEPTED, OrderStatus.COURIER_ASSIGNED) == 1) {
            outbox.add("order.events", orderId, new OrderCourierAssigned(orderId, customerOf(orderId)));
        } else {
            log.info("order {} no longer waiting for courier, assignment ignored", orderId);
        }
    }

    @Transactional
    public void onDelivered(UUID orderId) {
        // Şartlı geçiş: DELIVERED son durum, bundan sonra hiçbir yol siparişi değiştiremez
        if (orders.transition(orderId, OrderStatus.COURIER_ASSIGNED, OrderStatus.DELIVERED) == 1) {
            log.info("order {} delivered", orderId);
            outbox.add("order.events", orderId, new OrderDelivered(orderId, customerOf(orderId)));
            return;
        }
        if (orders.findById(orderId).orElseThrow().getStatus() == OrderStatus.CANCELLED) {
            // Yemek, iptal edilmiş (ve parası iade edilmekte olan) bir siparişe teslim edildi.
            // Otomatik bir düzeltme yok: iptal ve iade geri alınmaz, durumu bir insan karara bağlar.
            log.error("order {} was delivered after it had been cancelled, needs manual review", orderId);
        } else {
            log.info("order {} not waiting for delivery, event ignored", orderId);
        }
    }

    // OrderTimeoutJob çağırır: süresinde kurye bulunamadı.
    @Transactional
    public void onCourierTimeout(UUID orderId) {
        if (orders.transition(orderId, OrderStatus.ACCEPTED, OrderStatus.CANCELLED) == 1) {
            // İptal ve üç telafi komutu AYNI işlemde
            outbox.add("payment.commands", orderId, new RefundPayment(orderId));
            outbox.add("restaurant.commands", orderId, new CancelTicket(orderId));
            outbox.add("courier.commands", orderId, new CancelDelivery(orderId));
            announceCancelled(orderId, CancelReason.NO_COURIER);
            log.info("order {} cancelled: no courier found in {}", orderId, courierTimeout);
        }
    }

    // Müşteriye gidecek olay, durumu değiştiren işlemle AYNI işlemde yazılır: biri olup diğeri kaybolamaz
    private void announceCancelled(UUID orderId, CancelReason reason) {
        outbox.add("order.events", orderId, new OrderCancelled(orderId, customerOf(orderId), reason));
    }

    private String customerOf(UUID orderId) {
        return orders.findById(orderId).orElseThrow().getCustomerId();
    }
}