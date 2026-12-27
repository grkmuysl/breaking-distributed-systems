package com.gorkemuysal.food.order;

import java.util.UUID;

// restaurant → order olayı: "siparişi kabul ettim, hazırlamaya başlıyorum"
public record RestaurantAccepted(UUID orderId) {
}