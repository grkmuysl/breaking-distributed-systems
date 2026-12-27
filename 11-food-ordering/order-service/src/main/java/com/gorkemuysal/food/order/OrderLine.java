package com.gorkemuysal.food.order;

import jakarta.persistence.Embeddable;

import java.util.UUID;

// Siparişin bir satırı. Ad ve birim fiyat sipariş anında menü kopyasından KOPYALANIR (anlık görüntü):
// restoran sonradan fiyatı değiştirse de bu siparişin tutarı değişmez.
@Embeddable
public record OrderLine(UUID itemId, String name, long unitPriceKurus, int quantity) {

    public long lineTotalKurus() {
        return unitPriceKurus * quantity;
    }
}