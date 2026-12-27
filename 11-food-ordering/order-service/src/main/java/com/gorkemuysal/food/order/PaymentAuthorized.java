package com.gorkemuysal.food.order;

import java.util.UUID;

// payment'tan gelen olay. payment'takinin kopyası: paylaşılan şey JSON biçimi.
public record PaymentAuthorized(UUID orderId, UUID paymentId) {
}