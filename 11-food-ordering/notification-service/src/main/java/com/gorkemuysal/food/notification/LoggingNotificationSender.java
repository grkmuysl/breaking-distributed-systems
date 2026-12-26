package com.gorkemuysal.food.notification;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

// Gerçek sağlayıcı yerine şimdilik log'a yazar
@Component
class LoggingNotificationSender implements NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(LoggingNotificationSender.class);

    @Override
    public void send(String customerId, String text, String idempotencyKey) {
        log.info("notify {}: {} [{}]", customerId, text, idempotencyKey);
    }
}