package com.gorkemuysal.food.restaurant;

import java.util.UUID;

// restaurant → dış dünya olayı (restaurant.menu): bir ürünün güncel adı ve fiyatı.
// Olayın tamamı ürünün son hâlidir; "fiyat 20 TL arttı" gibi bir fark değil. Bu yüzden son mesaj tek başına yeter.
public record MenuItemChanged(UUID itemId, String restaurantId, String name, long priceKurus) {
}