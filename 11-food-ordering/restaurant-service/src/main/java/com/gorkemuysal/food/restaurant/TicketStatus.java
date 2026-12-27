package com.gorkemuysal.food.restaurant;

public enum TicketStatus {
    WAITING,    // restoran henüz cevap vermedi
    ACCEPTED,   // restoran siparişi kabul etti, hazırlamaya başlayacak
    REJECTED,   // restoran siparişi reddetti
    CANCELLED   // order siparişi iptal etti: hazırlanmayacak (kabul edilmiş olsa bile)
}