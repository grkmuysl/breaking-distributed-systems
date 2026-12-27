package com.gorkemuysal.food.restaurant;

import jakarta.persistence.Embeddable;

import java.util.UUID;

// Fişin bir satırı: mutfak ne hazırlayacağını, hangi fiyattan satıldığını görür
@Embeddable
public record TicketLine(UUID itemId, String name, long unitPriceKurus, int quantity) {

    public long lineTotalKurus() {
        return unitPriceKurus * quantity;
    }
}