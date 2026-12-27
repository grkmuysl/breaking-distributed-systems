package com.gorkemuysal.food.order;

import java.util.UUID;

// order → payment telafi komutu: "bu siparişin blokesini kaldır"
public record ReleasePayment(UUID orderId) {
}