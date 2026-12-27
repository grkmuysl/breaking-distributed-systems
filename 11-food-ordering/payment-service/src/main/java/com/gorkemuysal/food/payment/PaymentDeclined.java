package com.gorkemuysal.food.payment;

import java.util.UUID;

// payment → order olayı: "banka kartı reddetti"
public record PaymentDeclined(UUID orderId) {
}