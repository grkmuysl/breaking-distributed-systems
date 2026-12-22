package com.gorkemuysal.checkout;

public enum PaymentStatus {
    PENDING,       // PSP'yi aramak üzereyiz
    PAID,          // PSP "çektim" dedi
    UNKNOWN,       // PSP cevap vermedi: çekilmiş de olabilir, çekilmemiş de
    NOT_CHARGED    // kesinlikle çekilmedi
}