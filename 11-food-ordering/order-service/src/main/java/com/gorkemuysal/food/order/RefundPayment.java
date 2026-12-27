package com.gorkemuysal.food.order;

import java.util.UUID;

// order → payment komutu: "bu siparişin parasını müşteriye geri ver" (paranın o anki durumuna payment karar verir)
public record RefundPayment(UUID orderId) {
}