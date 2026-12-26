package com.gorkemuysal.food.order;

public enum OrderStatus {
    PAYMENT_PENDING,       // para bloke edilmeyi bekliyor
    AWAITING_RESTAURANT,   // para bloke edildi, restoran onayı bekleniyor
    ACCEPTED,              // restoran kabul etti, yemek hazırlanıyor; artık iptal yok
    CANCELLED              // iptal edildi (son durum)
}