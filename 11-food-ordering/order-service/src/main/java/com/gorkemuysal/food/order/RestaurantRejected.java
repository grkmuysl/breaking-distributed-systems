package com.gorkemuysal.food.order;

import java.util.UUID;

// restaurant → order olayı: "siparişi hazırlayamam"
public record RestaurantRejected(UUID orderId) {
}