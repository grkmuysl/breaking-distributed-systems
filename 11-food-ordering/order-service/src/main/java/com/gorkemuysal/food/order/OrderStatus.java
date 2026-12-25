package com.gorkemuysal.food.order;

public enum OrderStatus {
    PAYMENT_PENDING,       // para bloke edilmeyi bekliyor
    AWAITING_RESTAURANT,   // para bloke edildi, restoran onayı bekleniyor
    CANCELLED              // iptal edildi (son durum)
}