package com.gorkemuysal.food.order;

import java.util.UUID;

// order → dış dünya olayları (order.events): müşterinin göreceği durum değişiklikleri.
// Her olay müşteriyi de taşır: dinleyen, "bu kimin siparişi" diye order'a sormak zorunda kalmasın.
public final class OrderEvents {

    private OrderEvents() {
    }

    public enum CancelReason { PAYMENT_DECLINED, PAYMENT_FAILED, RESTAURANT_REJECTED, RESTAURANT_TIMEOUT, NO_COURIER }

    public record OrderAccepted(UUID orderId, String customerId) {}

    public record OrderCourierAssigned(UUID orderId, String customerId) {}

    public record OrderDelivered(UUID orderId, String customerId) {}

    public record OrderCancelled(UUID orderId, String customerId, CancelReason reason) {}
}