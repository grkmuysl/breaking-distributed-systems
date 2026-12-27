package com.gorkemuysal.food.notification;

import com.gorkemuysal.food.messaging.Inbox;
import com.gorkemuysal.food.messaging.ProcessedMessageRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

// order.events'i dinler ve müşteriye bildirim gönderir. Kimse bu servise "bildirim gönder" demez:
// order yalnızca "bu oldu" der, bu servis duyup kendi işini yapar (koreografi).
@Component
class OrderEventListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

    private final NotificationSender sender;
    private final Inbox inbox;
    private final ProcessedMessageRepository processed;
    private final TransactionTemplate tx;
    private final JsonMapper json;
    private final OrderProgressRepository progress;

    OrderEventListener(NotificationSender sender, Inbox inbox, ProcessedMessageRepository processed,
                       OrderProgressRepository progress, TransactionTemplate tx, JsonMapper json) {
        this.sender = sender;
        this.inbox = inbox;
        this.processed = processed;
        this.progress = progress;
        this.tx = tx;
        this.json = json;
    }

    // Bilerek @Transactional DEĞİL: dış sağlayıcı çağrısı veritabanı işleminin dışında yapılır.
    @KafkaListener(topics = "order.events", groupId = "notification-service")
    void on(ConsumerRecord<String, String> record) {
        String type = new String(record.headers().lastHeader("type").value(), StandardCharsets.UTF_8);
        String messageKey = type + ":" + record.key();
        if (processed.existsById(messageKey)) {
            log.info("duplicate {} ignored", messageKey);
            return;
        }

        String text = textFor(type);
        if (text == null) {
            // Bilmediğimiz bir olay türü bozuk değildir: order ileride yeni olaylar yayınlayabilir. Atla.
            log.warn("unknown event type {} for {}, skipped", type, record.key());
            return;
        }
        JsonNode event = parse(record.value());
        if (type.equals("OrderCancelled")) {
            text += reasonText(event.path("reason").asString(""));
        }

        // Müşteri bu siparişte daha ileri bir aşamayı zaten gördüyse bu olay bayat: gönderme.
        // Yine de kaydet ki tekrar gelirse yeniden değerlendirilmesin.
        String orderId = record.key();
        int stage = stageOf(type);
        if (progress.findById(orderId).map(p -> p.getStage() >= stage).orElse(false)) {
            log.info("stale {} skipped: customer already told about a later stage", messageKey);
            tx.executeWithoutResult(status -> inbox.firstTime(messageKey));
            return;
        }

        // 1) Önce gönder. Anahtar olaydan türetilir, her denemede AYNI: sağlayıcı tekrarı tanır.
        //    Gönderim hata fırlatırsa kayıt yapılmaz, Kafka mesajı yeniden verir.
        sender.send(event.get("customerId").asString(), text, "notification:" + messageKey);
        // 2) Sonra kaydet. Arada çökersek mesaj yeniden işlenir: bildirim belki iki kez denenir, ama kaybolmaz.
        //    Aşama da aynı işlemde ileri taşınır.
        tx.executeWithoutResult(status -> {
            inbox.firstTime(messageKey);
            progress.advance(orderId, stage);
        });
    }

    // Siparişin müşteri açısından ilerleyişi. İptal ve teslim son aşamadır: ikisinden sonra bir şey gelmez.
    private static int stageOf(String type) {
        return switch (type) {
            case "OrderAccepted" -> 1;
            case "OrderCourierAssigned" -> 2;
            case "OrderDelivered", "OrderCancelled" -> 3;
            default -> throw new IllegalArgumentException(type);   // textFor bilinmeyen türü zaten eledi
        };
    }

    // Okunamayan ya da müşterisi olmayan olay kalıcı olarak bozuktur: yeniden denemek bir şey değiştirmez
    private JsonNode parse(String value) {
        JsonNode event;
        try {
            event = json.readTree(value);
        } catch (JacksonException e) {
            throw new MalformedEventException("not valid JSON", e);
        }
        if (!event.path("customerId").isString() || event.path("customerId").asString().isBlank()) {
            throw new MalformedEventException("customerId missing", null);
        }
        return event;
    }

    private static String textFor(String type) {
        return switch (type) {
            case "OrderAccepted" -> "Siparişin restoran tarafından onaylandı, hazırlanıyor.";
            case "OrderCourierAssigned" -> "Bir kurye siparişini teslim almaya gidiyor.";
            case "OrderDelivered" -> "Siparişin teslim edildi. Afiyet olsun!";
            case "OrderCancelled" -> "Siparişin iptal edildi: ";
            default -> null;
        };
    }

    private static String reasonText(String reason) {
        return switch (reason) {
            case "PAYMENT_DECLINED" -> "kartın reddedildi.";
            case "PAYMENT_FAILED" -> "ödemen alınamadı, karttaki bloke kaldırılacak.";
            case "RESTAURANT_REJECTED" -> "restoran siparişi kabul etmedi, karttaki bloke kaldırılacak.";
            case "RESTAURANT_TIMEOUT" -> "restoran zamanında cevap vermedi, karttaki bloke kaldırılacak.";
            case "NO_COURIER" -> "kurye bulunamadı, ödediğin tutar iade edilecek.";
            default -> "beklenmeyen bir sorun oluştu.";
        };
    }
}