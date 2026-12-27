package com.gorkemuysal.food.order;

import java.util.UUID;

// restaurant → dış dünya olayı (restaurant.menu): bir ürünün güncel adı ve fiyatı
public record MenuItemChanged(UUID itemId, String restaurantId, String name, long priceKurus) {
}