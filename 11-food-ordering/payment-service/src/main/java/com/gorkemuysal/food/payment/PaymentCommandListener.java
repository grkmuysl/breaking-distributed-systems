package com.gorkemuysal.food.payment;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

// Sadece mesajı çözer ve yönlendirir. İşlem sınırlarını PaymentService çiziyor,
// çünkü bankayı çağırırken bir işlemin içinde olmak istemiyoruz.
@Component
class PaymentCommandListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentCommandListener.class);

    private final PaymentService paymentService;
    private final JsonMapper json;

    PaymentCommandListener(PaymentService paymentService, JsonMapper json) {
        this.paymentService = paymentService;
        this.json = json;
    }

    @KafkaListener(topics = "payment.commands", groupId = "payment-service")
    void on(ConsumerRecord<String, String> record) {
        String type = new String(record.headers().lastHeader("type").value(), StandardCharsets.UTF_8);
        String messageKey = type + ":" + record.key();   // işin kendisinden türeyen anahtar

        switch (type) {
            case "AuthorizePayment" -> paymentService.authorize(messageKey,
                    json.readValue(record.value(), AuthorizePayment.class));
            case "ReleasePayment" -> paymentService.release(messageKey,
                    json.readValue(record.value(), ReleasePayment.class));
            case "CapturePayment" -> paymentService.capture(messageKey,
                    json.readValue(record.value(), CapturePayment.class));
            case "RefundPayment" -> paymentService.refund(messageKey,
                    json.readValue(record.value(), RefundPayment.class));
            default -> log.warn("unknown command type {} for {}, skipped", type, record.key());
        }
    }
}