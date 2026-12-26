package com.gorkemuysal.food.order;

import java.util.UUID;

// order → restaurant komutu: "bu siparişin fişini iptal et, hazırlama"
public record CancelTicket(UUID orderId) {
}