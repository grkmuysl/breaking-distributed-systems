package com.gorkemuysal.food.restaurant;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

// Menüdeki bir ürün ve şu anki fiyatı. Fiyatın sahibi restoran.
@Entity
@Table(name = "menu_items")
public class MenuItem {

    @Id
    private UUID id;

    private String restaurantId;
    private String name;
    private long priceKurus;
    private Instant updatedAt;

    // Bir önceki fiyat ve fiyatın değiştiği an. Order'ın kopyası geride kalabildiği için
    // eski fiyattan gelen siparişler kısa bir süre daha kabul edilir.
    private Long previousPriceKurus;
    private Instant priceChangedAt;

    protected MenuItem() {
    }

    public MenuItem(UUID id, String restaurantId, String name, long priceKurus) {
        this.id = id;
        this.restaurantId = restaurantId;
        update(name, priceKurus);
    }

    void update(String name, long priceKurus) {
        Instant now = Instant.now();
        if (this.priceKurus != 0 && this.priceKurus != priceKurus) {
            this.previousPriceKurus = this.priceKurus;
            this.priceChangedAt = now;
        }
        this.name = name;
        this.priceKurus = priceKurus;
        this.updatedAt = now;
    }

    // Bu fiyattan satış kabul edilir mi? Güncel fiyat her zaman; bir önceki fiyat yalnızca
    // değişiklikten sonraki tolerans süresi içinde. Saatlerin ikisi de restoranın kendi saati.
    boolean honors(long unitPriceKurus, Instant now, Duration grace) {
        if (unitPriceKurus == priceKurus) {
            return true;
        }
        return previousPriceKurus != null
                && unitPriceKurus == previousPriceKurus
                && now.isBefore(priceChangedAt.plus(grace));
    }

    public UUID getId() { return id; }
    public String getRestaurantId() { return restaurantId; }
    public String getName() { return name; }
    public long getPriceKurus() { return priceKurus; }
    public Instant getUpdatedAt() { return updatedAt; }
}