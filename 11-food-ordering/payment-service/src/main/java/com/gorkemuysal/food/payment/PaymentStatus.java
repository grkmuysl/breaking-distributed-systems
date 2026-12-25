package com.gorkemuysal.food.payment;

public enum PaymentStatus {
    PENDING,      // bankaya sorduk, cevabı bilmiyoruz
    AUTHORIZED,   // para bloke edildi
    DECLINED,     // banka kartı reddetti
    RELEASING,    // blokeyi kaldırmaya karar verdik, banka henüz "kaldırdım" demedi
    RELEASED      // banka blokeyi kaldırdığını onayladı
}