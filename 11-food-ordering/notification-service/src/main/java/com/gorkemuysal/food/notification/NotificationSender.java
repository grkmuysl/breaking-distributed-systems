package com.gorkemuysal.food.notification;

// Dış bildirim sağlayıcısı (push/SMS). Aynı idempotencyKey ile gelen ikinci istek
// sağlayıcı tarafından tanınır ve müşteriye ikinci kez iletilmez.
public interface NotificationSender {

    void send(String customerId, String text, String idempotencyKey);
}