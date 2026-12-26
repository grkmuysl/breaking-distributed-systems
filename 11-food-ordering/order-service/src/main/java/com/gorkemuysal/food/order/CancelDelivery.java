package com.gorkemuysal.food.order;

import java.util.UUID;

// order → courier komutu: "bu siparişe kurye arama, atadıysan kuryeyi serbest bırak"
public record CancelDelivery(UUID orderId) {
}