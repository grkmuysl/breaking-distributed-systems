package com.gorkemuysal.food.order;

import java.util.UUID;

// courier → order olayı: "bu siparişe şu kurye atandı"
public record CourierAssigned(UUID orderId, UUID courierId) {
}