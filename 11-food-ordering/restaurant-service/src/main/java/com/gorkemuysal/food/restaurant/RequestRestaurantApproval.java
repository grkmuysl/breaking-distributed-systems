package com.gorkemuysal.food.restaurant;

import java.util.List;
import java.util.UUID;

// order → restaurant komutu: "bu siparişi onaylıyor musun?" Satırlar sipariş anındaki fiyatlarla gelir.
public record RequestRestaurantApproval(UUID orderId, String restaurantId, long totalKurus, List<TicketLine> lines) {
}