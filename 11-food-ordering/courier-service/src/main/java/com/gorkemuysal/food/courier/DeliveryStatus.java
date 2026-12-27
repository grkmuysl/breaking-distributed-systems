package com.gorkemuysal.food.courier;

public enum DeliveryStatus {
    SEARCHING,   // kurye aranıyor
    ASSIGNED,    // bir kurye atandı
    DELIVERED,   // kurye yemeği teslim etti (son durum)
    CANCELLED    // sipariş iptal edildi: kurye aranmıyor, atanmış kurye serbest bırakıldı
}