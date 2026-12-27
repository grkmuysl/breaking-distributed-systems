package com.gorkemuysal.food.notification;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

// Sahte sağlayıcı: gerçek bir push/SMS sağlayıcısı gibi idempotency anahtarını hatırlar.
// Aynı anahtarla gelen ikinci istek müşterinin telefonuna ikinci kez düşmez.
class FakeProvider implements NotificationSender {

    final List<String> attempts = new CopyOnWriteArrayList<>();          // gelen her istek (anahtarı)
    final Map<String, String> phone = new ConcurrentHashMap<>();          // müşteriye ulaşanlar: anahtar → mesaj
    final Set<String> loseResponseOnce = ConcurrentHashMap.newKeySet();   // bu anahtarlarda cevap bir kez kaybolsun
    final Map<String, Integer> unavailableFor = new ConcurrentHashMap<>(); // bu anahtarın ilk N denemesinde sağlayıcı kapalı
    volatile boolean down;                                                // sağlayıcı tamamen kapalı

    @Override
    public void send(String customerId, String text, String idempotencyKey) {
        attempts.add(idempotencyKey);
        if (down || unavailableFor.getOrDefault(idempotencyKey, 0) >= attemptsFor(idempotencyKey)) {
            throw new IllegalStateException("provider unavailable");   // geçici hata: bildirim ulaşmadı
        }
        phone.putIfAbsent(idempotencyKey, customerId + ": " + text);
        if (loseResponseOnce.remove(idempotencyKey)) {
            // Bildirim müşteriye ulaştı ama sağlayıcının cevabı bize gelmedi (zaman aşımı)
            throw new IllegalStateException("provider response lost for " + idempotencyKey);
        }
    }

    long attemptsFor(String idempotencyKey) {
        return attempts.stream().filter(idempotencyKey::equals).count();
    }
}