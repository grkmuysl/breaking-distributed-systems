package com.gorkemuysal.food.order;

import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

// Sepetteki satırları menü kopyasındaki fiyatlarla fiyatlandırır. Fiyatın tek kaynağı burası.
@Component
class Pricing {

    record Requested(UUID itemId, int quantity) {}

    // Kopyada olmayan ya da bu restorana ait olmayan ürün
    static class UnknownItemException extends RuntimeException {
        final UUID itemId;

        UnknownItemException(UUID itemId) {
            super("unknown item " + itemId);
            this.itemId = itemId;
        }
    }

    private final MenuCopyRepository menuCopy;

    Pricing(MenuCopyRepository menuCopy) {
        this.menuCopy = menuCopy;
    }

    List<OrderLine> price(String restaurantId, List<Requested> requested) {
        List<OrderLine> lines = new ArrayList<>();
        for (Requested r : requested) {
            MenuCopyItem item = menuCopy.findById(r.itemId())
                    .filter(i -> i.getRestaurantId().equals(restaurantId))
                    .orElseThrow(() -> new UnknownItemException(r.itemId()));
            lines.add(new OrderLine(item.getItemId(), item.getName(), item.getPriceKurus(), r.quantity()));
        }
        return lines;
    }
}