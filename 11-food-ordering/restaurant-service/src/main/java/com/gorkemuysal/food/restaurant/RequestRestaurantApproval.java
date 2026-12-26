package com.gorkemuysal.food.restaurant;

import java.util.UUID;

// order → restaurant komutu: "bu siparişi onaylıyor musun?"
public record RequestRestaurantApproval(UUID orderId, String restaurantId, long totalKurus) {
}