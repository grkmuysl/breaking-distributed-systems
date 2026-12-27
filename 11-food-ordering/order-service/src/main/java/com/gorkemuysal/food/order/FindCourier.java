package com.gorkemuysal.food.order;

import java.util.UUID;

// order → courier komutu: "bu siparişe bir kurye bul"
public record FindCourier(UUID orderId) {
}