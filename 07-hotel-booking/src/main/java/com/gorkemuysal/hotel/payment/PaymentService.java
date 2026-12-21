package com.gorkemuysal.hotel.payment;

import com.gorkemuysal.hotel.messaging.EventType;
import com.gorkemuysal.hotel.messaging.KafkaTopics;
import com.gorkemuysal.hotel.messaging.Messaging;
import com.gorkemuysal.hotel.messaging.SagaEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private static final String SERVICE = "payment";

    private final PaymentRepository payments;
    private final Messaging messaging;

    private static final int CARD_LIMIT = 1000;   // deney için: üstü reddedilir

    private final long processingDelayMs;

    public PaymentService(PaymentRepository payments, Messaging messaging,
                          @Value("${payment.processing-delay-ms:0}") long processingDelayMs) {
        this.payments = payments;
        this.messaging = messaging;
        this.processingDelayMs = processingDelayMs;
    }

    @KafkaListener(topics = KafkaTopics.BOOKING_EVENTS, groupId = SERVICE)
    @Transactional
    public void onEvent(String payload) throws InterruptedException {
        SagaEvent event = messaging.parse(payload);
        switch (event.type()) {
            case ROOM_RESERVED -> {
                if (!messaging.firstTime(SERVICE, event)) return;
                Thread.sleep(processingDelayMs);   // testte yavaş ödemeyi taklit eder

                if (event.amount() > CARD_LIMIT) {
                    messaging.publish(SERVICE, event.next(EventType.PAYMENT_REJECTED));
                    return;
                }

                payments.save(new Payment(event.bookingId(), event.userId(), event.amount()));
                messaging.publish(SERVICE, event.next(EventType.PAYMENT_COMPLETED));
            }
            default -> { }
        }
    }
}