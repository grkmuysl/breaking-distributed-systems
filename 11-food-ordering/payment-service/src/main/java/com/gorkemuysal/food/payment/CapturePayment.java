package com.gorkemuysal.food.payment;

import java.util.UUID;

// order → payment komutu: "bloke edilen parayı tahsil et"
public record CapturePayment(UUID orderId) {
}