package com.gorkemuysal.food.restaurant;

import java.util.UUID;

// restaurant → order olayı: "siparişi kabul ettim, hazırlamaya başlıyorum"
public record RestaurantAccepted(UUID orderId) {
}