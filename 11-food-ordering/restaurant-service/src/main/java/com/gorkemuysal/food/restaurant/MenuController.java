package com.gorkemuysal.food.restaurant;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

// Restoranın menüsünü yönettiği uç nokta
@RestController
@RequestMapping("/restaurants/{restaurantId}/menu")
class MenuController {

    record MenuItemRequest(String name, long priceKurus) {}

    private final MenuService menuService;

    MenuController(MenuService menuService) {
        this.menuService = menuService;
    }

    @PutMapping("/{itemId}")
    ResponseEntity<Void> put(@PathVariable String restaurantId, @PathVariable UUID itemId,
                             @RequestBody MenuItemRequest request) {
        if (request.name() == null || request.name().isBlank() || request.priceKurus() <= 0) {
            return ResponseEntity.badRequest().build();
        }
        if (!menuService.put(itemId, restaurantId, request.name(), request.priceKurus())) {
            return ResponseEntity.status(409).build();   // ürün başka bir restoranın
        }
        return ResponseEntity.ok().build();
    }
}