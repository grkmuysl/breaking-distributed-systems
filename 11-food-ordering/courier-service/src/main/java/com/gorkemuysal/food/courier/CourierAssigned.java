package com.gorkemuysal.food.courier;

import java.util.UUID;

// courier → order olayı: "bu siparişe şu kurye atandı"
public record CourierAssigned(UUID orderId, UUID courierId) {
}