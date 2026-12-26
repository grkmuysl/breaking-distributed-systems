package com.gorkemuysal.food.order;

import java.util.UUID;

// courier → order olayı: "bu siparişin yemeği teslim edildi"
public record DeliveryCompleted(UUID orderId, UUID courierId) {
}