package com.gorkemuysal.food.payment;

public enum PaymentStatus {
    PENDING,      // bankaya sorduk, cevabı bilmiyoruz
    AUTHORIZED,   // para bloke edildi
    DECLINED,     // banka kartı reddetti
    RELEASING,    // blokeyi kaldırmaya karar verdik, banka henüz "kaldırdım" demedi
    RELEASED,     // banka blokeyi kaldırdığını onayladı
    CAPTURING,    // tahsil etmeye karar verdik, banka henüz "tahsil ettim" demedi
    CAPTURED,     // banka parayı tahsil ettiğini onayladı
    REFUNDING,    // iade etmeye karar verdik, banka henüz "iade ettim" demedi
    REFUNDED      // banka parayı müşteriye geri verdiğini onayladı
}