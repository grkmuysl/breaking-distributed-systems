package com.gorkemuysal.food.restaurant;

import java.util.UUID;

// restaurant → order olayı: "siparişi hazırlayamam"
public record RestaurantRejected(UUID orderId) {
}