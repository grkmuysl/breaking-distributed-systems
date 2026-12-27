package com.gorkemuysal.food.courier;

import java.util.UUID;

// order → courier komutu: "bu siparişe kurye arama, atadıysan kuryeyi serbest bırak"
public record CancelDelivery(UUID orderId) {
}