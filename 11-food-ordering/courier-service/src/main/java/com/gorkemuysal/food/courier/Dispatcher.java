package com.gorkemuysal.food.courier;

import com.gorkemuysal.food.messaging.Outbox;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

// Bir siparişe kurye atamayı dener. Tek işlemde: teslimatı kilitle, bir kurye kap, ata, olayı yaz.
@Service
class Dispatcher {

    private static final Logger log = LoggerFactory.getLogger(Dispatcher.class);

    private final DeliveryRepository deliveries;
    private final CourierRepository couriers;
    private final Outbox outbox;

    Dispatcher(DeliveryRepository deliveries, CourierRepository couriers, Outbox outbox) {
        this.deliveries = deliveries;
        this.couriers = couriers;
        this.outbox = outbox;
    }

    @Transactional
    boolean tryAssign(UUID orderId) {
        // 1) Aynı sipariş için iki deneme aynı anda ilerlemesin: teslimat satırını kilitle
        Delivery delivery = deliveries.lockByOrderId(orderId).orElse(null);
        if (delivery == null || delivery.getStatus() != DeliveryStatus.SEARCHING) {
            return false;   // yok ya da zaten atanmış
        }

        // 2) Boştaki kuryeleri sırayla kapmaya çalış; başkası bizden önce kaptıysa sıradakine geç
        for (Courier candidate : couriers.findTop10ByStatusOrderByAvailableSinceAsc(CourierStatus.AVAILABLE)) {
            if (couriers.claim(candidate.getId(), orderId) == 1) {
                deliveries.assign(orderId, candidate.getId());
                outbox.add("courier.events", orderId, new CourierAssigned(orderId, candidate.getId()));
                log.info("courier {} assigned to order {}", candidate.getName(), orderId);
                return true;
            }
        }
        log.info("no courier available for order {}, still searching", orderId);
        return false;
    }

    // Siparişi iptal et. Atama ile AYNI satırı kilitler: ikisi aynı anda gelirse biri diğerini bekler,
    // sırası gelen satırı güncel haliyle görür. Böylece "kurye atandı ama iptal bunu kaçırdı" olamaz.
    @Transactional
    void cancel(UUID orderId) {
        Delivery delivery = deliveries.lockByOrderId(orderId).orElse(null);
        if (delivery == null) {
            log.warn("no delivery for order {}, nothing to cancel", orderId);
            return;
        }
        switch (delivery.getStatus()) {
            case SEARCHING -> log.info("order {} cancelled while searching, search stopped", orderId);
            case ASSIGNED -> {
                // Kuryeyi aynı işlemde serbest bırak: teslimat CANCELLED olup kurye BUSY kalamaz (D4)
                couriers.release(delivery.getCourierId(), orderId, Instant.now());
                log.info("order {} cancelled, courier {} released", orderId, delivery.getCourierId());
            }
            case DELIVERED -> {
                log.info("order {} already delivered, late cancel ignored", orderId);
                return;   // teslim edilmiş yemek geri alınamaz
            }
            case CANCELLED -> {
                return;   // zaten iptal
            }
        }
        deliveries.cancel(orderId);
    }

    enum Outcome { COMPLETED, ALREADY_COMPLETED, CONFLICT, NOT_FOUND }

    // Kurye "teslim ettim" dedi. Atama ve iptalle AYNI satırı kilitler: iptal ile aynı anda gelirse
    // hangisi önce kilidi alırsa o kazanır, diğeri satırı güncel haliyle görür.
    @Transactional
    Outcome complete(UUID orderId, UUID courierId) {
        Delivery delivery = deliveries.lockByOrderId(orderId).orElse(null);
        if (delivery == null) {
            return Outcome.NOT_FOUND;
        }
        if (!courierId.equals(delivery.getCourierId())) {
            return Outcome.CONFLICT;   // bu teslimat bu kuryenin değil
        }
        return switch (delivery.getStatus()) {
            case DELIVERED -> Outcome.ALREADY_COMPLETED;   // tekrar gelen istek: sonuç aynı
            case ASSIGNED -> {
                // Teslimat, kuryenin boşa çıkması ve order'a gidecek olay AYNI işlemde
                deliveries.complete(orderId);
                couriers.release(courierId, orderId, Instant.now());
                outbox.add("courier.events", orderId, new DeliveryCompleted(orderId, courierId));
                log.info("order {} delivered by courier {}", orderId, courierId);
                yield Outcome.COMPLETED;
            }
            case SEARCHING, CANCELLED -> Outcome.CONFLICT;
        };
    }
}