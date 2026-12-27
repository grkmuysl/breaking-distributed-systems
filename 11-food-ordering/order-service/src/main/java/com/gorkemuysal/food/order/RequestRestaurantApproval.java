package com.gorkemuysal.food.order;

import java.util.List;
import java.util.UUID;

// order → restaurant komutu: "bu siparişi onaylıyor musun?" Satırlar sipariş anındaki fiyatlarla gider.
public record RequestRestaurantApproval(UUID orderId, String restaurantId, long totalKurus, List<OrderLine> lines) {
}