package com.gorkemuysal.food.payment;

import java.util.UUID;

// order → payment komutu: "bu siparişin parasını müşteriye geri ver"
public record RefundPayment(UUID orderId) {
}