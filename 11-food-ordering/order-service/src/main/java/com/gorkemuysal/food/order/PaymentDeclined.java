package com.gorkemuysal.food.order;

import java.util.UUID;

// payment'tan gelen olay: "banka kartı reddetti"
public record PaymentDeclined(UUID orderId) {
}