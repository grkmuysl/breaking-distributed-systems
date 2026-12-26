package com.gorkemuysal.food.order;

public enum OrderStatus {
    PAYMENT_PENDING,       // para bloke edilmeyi bekliyor
    AWAITING_RESTAURANT,   // para bloke edildi, restoran onayı bekleniyor
    ACCEPTED,              // restoran kabul etti, yemek hazırlanıyor, kurye aranıyor; müşteri artık iptal edemez
    COURIER_ASSIGNED,      // kurye bulundu
    DELIVERED,             // yemek teslim edildi (son durum)
    CANCELLED              // iptal edildi (son durum)
}