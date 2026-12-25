package com.gorkemuysal.food.payment;

import java.util.UUID;

// order'dan gelen telafi komutu: "bu siparişin blokesini kaldır"
public record ReleasePayment(UUID orderId) {
}