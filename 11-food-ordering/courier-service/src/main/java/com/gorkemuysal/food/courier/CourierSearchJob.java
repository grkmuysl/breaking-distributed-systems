package com.gorkemuysal.food.courier;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

// Kurye bekleyen teslimatlara sabit aralıklarla yeniden kurye arar.
// Aralık sabit: sorduğumuz şey kendi veritabanımız, zor durumdaki bir dış servis değil.
// Beklemeyi uzatmak yalnızca müşterinin yemeğini geciktirir.
@Component
class CourierSearchJob {

    private final DeliveryRepository deliveries;
    private final Dispatcher dispatcher;

    CourierSearchJob(DeliveryRepository deliveries, Dispatcher dispatcher) {
        this.deliveries = deliveries;
        this.dispatcher = dispatcher;
    }

    @Scheduled(fixedDelayString = "${courier.search.interval-ms:10000}")
    void run() {
        // En uzun süredir bekleyen önce: yeni gelen sipariş, bekleyenin önüne geçemez
        for (Delivery delivery : deliveries.findTop50ByStatusOrderByCreatedAtAsc(DeliveryStatus.SEARCHING)) {
            if (!dispatcher.tryAssign(delivery.getOrderId())) {
                return;   // boşta kurye kalmadı: sıradakileri denemeye gerek yok, bir sonraki turu bekle
            }
        }
    }
}