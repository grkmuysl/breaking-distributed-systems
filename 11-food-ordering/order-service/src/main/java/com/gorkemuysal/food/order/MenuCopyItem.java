package com.gorkemuysal.food.order;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.util.UUID;

// Restoran menüsünün order'daki kopyası. Sahibi restoran; burada yalnızca restaurant.menu olaylarıyla güncellenir.
@Entity
@Table(name = "menu_copy")
public class MenuCopyItem {

    @Id
    private UUID itemId;

    private String restaurantId;
    private String name;
    private long priceKurus;

    protected MenuCopyItem() {
    }

    public MenuCopyItem(UUID itemId, String restaurantId, String name, long priceKurus) {
        this.itemId = itemId;
        this.restaurantId = restaurantId;
        this.name = name;
        this.priceKurus = priceKurus;
    }

    public UUID getItemId() { return itemId; }
    public String getRestaurantId() { return restaurantId; }
    public String getName() { return name; }
    public long getPriceKurus() { return priceKurus; }
}