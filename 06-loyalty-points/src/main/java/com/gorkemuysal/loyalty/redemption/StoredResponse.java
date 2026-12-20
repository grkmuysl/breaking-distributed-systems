package com.gorkemuysal.loyalty.redemption;

// İstemciye dönen yanıt: aynı key ile tekrar gelinirse aynısı döndürülecek
public record StoredResponse(int status, String body) {
}