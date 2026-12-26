package com.gorkemuysal.food.courier;

import java.util.UUID;

// order → courier komutu: "bu siparişe bir kurye bul"
public record FindCourier(UUID orderId) {
}