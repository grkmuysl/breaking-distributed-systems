package com.gorkemuysal.food.restaurant;

import com.gorkemuysal.food.messaging.Outbox;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
class MenuService {

    private final MenuItemRepository menu;
    private final Outbox outbox;

    MenuService(MenuItemRepository menu, Outbox outbox) {
        this.menu = menu;
        this.outbox = outbox;
    }

    // Ürünü ekle ya da güncelle; değişiklik ve olay AYNI işlemde yazılır
    // false: ürün başka bir restoranın, değiştirilmedi
    @Transactional
    boolean put(UUID itemId, String restaurantId, String name, long priceKurus) {
        MenuItem item = menu.findById(itemId).orElse(null);
        if (item == null) {
            menu.save(new MenuItem(itemId, restaurantId, name, priceKurus));
        } else if (!item.getRestaurantId().equals(restaurantId)) {
            return false;
        } else {
            item.update(name, priceKurus);
        }
        // Anahtar ürün kimliği: sıkıştırılmış topic her ürün için son mesajı saklar
        outbox.add("restaurant.menu", itemId, new MenuItemChanged(itemId, restaurantId, name, priceKurus));
        return true;
    }
}