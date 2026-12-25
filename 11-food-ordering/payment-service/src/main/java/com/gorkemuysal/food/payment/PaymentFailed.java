package com.gorkemuysal.food.payment;

import java.util.UUID;

// payment → order olayı: "bankadan zamanında sonuç alınamadı, ödemeden vazgeçildi, olası bloke kaldırılıyor"
public record PaymentFailed(UUID orderId) {
}