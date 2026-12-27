package com.gorkemuysal.food.courier;

import java.util.UUID;

// courier → order olayı: "bu siparişin yemeği teslim edildi"
public record DeliveryCompleted(UUID orderId, UUID courierId) {
}