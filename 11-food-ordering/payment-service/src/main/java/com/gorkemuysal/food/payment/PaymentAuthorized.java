package com.gorkemuysal.food.payment;

import java.util.UUID;

// payment → order olayı: "bu siparişin parası bloke edildi"
public record PaymentAuthorized(UUID orderId, UUID paymentId) {
}