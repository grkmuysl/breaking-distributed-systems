package com.gorkemuysal.food.order;

import java.util.List;
import java.util.UUID;

// Fiyatlandırmayla ilgilenmeyen testler için: istenen toplamı tutan tek satırlık sepet
final class TestOrders {

    private TestOrders() {
    }

    static List<OrderLine> oneLine(long totalKurus) {
        return List.of(new OrderLine(UUID.randomUUID(), "Test pizza", totalKurus, 1));
    }
}