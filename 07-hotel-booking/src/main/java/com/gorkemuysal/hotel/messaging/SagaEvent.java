package com.gorkemuysal.hotel.messaging;

import java.util.UUID;

// Servisler birbirinin tablosunu okuyamaz; bu yüzden olay, sonraki servisin ihtiyaç duyacağı her şeyi taşır.
public record SagaEvent(String eventId, EventType type, String bookingId, String userId, String roomType, int amount) {

    public static SagaEvent first(EventType type, String bookingId, String userId, String roomType, int amount) {
        return new SagaEvent(UUID.randomUUID().toString(), type, bookingId, userId, roomType, amount);
    }

    // Aynı saga'nın sıradaki olayı: veriler aynı, eventId yeni
    public SagaEvent next(EventType nextType) {
        return first(nextType, bookingId, userId, roomType, amount);
    }
}