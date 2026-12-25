package com.gorkemuysal.food.order;

import java.util.UUID;

// order → payment komutu: "bu sipariş için şu tutarı bloke et"
public record AuthorizePayment(UUID orderId, String customerId, long amountKurus) {
}