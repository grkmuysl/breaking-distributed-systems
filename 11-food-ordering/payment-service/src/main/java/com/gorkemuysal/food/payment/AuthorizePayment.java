package com.gorkemuysal.food.payment;

import java.util.UUID;

// order'dan gelen komut. Sınıf order'dakinin kopyası: servisler kod değil, mesaj biçimi paylaşır.
public record AuthorizePayment(UUID orderId, String customerId, long amountKurus) {
}