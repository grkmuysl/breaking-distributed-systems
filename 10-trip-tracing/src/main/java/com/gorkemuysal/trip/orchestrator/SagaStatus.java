package com.gorkemuysal.trip.orchestrator;

import java.util.Set;

public enum SagaStatus {
    STARTED,           // uçuş isteniyor
    FLIGHT_RESERVED,   // uçuş tamam, otel isteniyor
    HOTEL_RESERVED,    // otel tamam, araç isteniyor
    CAR_RESERVED,      // araç tamam, ödeme isteniyor
    COMPLETED,         // ödeme alındı, bitti
    COMPENSATING,      // bir adım başarısız, öncekiler geri alınıyor
    FAILED;            // geri alma bitti

    // Bu durumdan hangi durumlara geçilebilir?
    private Set<SagaStatus> next() {
        return switch (this) {
            case STARTED -> Set.of(FLIGHT_RESERVED, COMPENSATING, FAILED);  // uçuş yoksa geri alınacak bir şey de yok
            case FLIGHT_RESERVED -> Set.of(HOTEL_RESERVED, COMPENSATING);
            case HOTEL_RESERVED -> Set.of(CAR_RESERVED, COMPENSATING);
            case CAR_RESERVED -> Set.of(COMPLETED, COMPENSATING);
            case COMPENSATING -> Set.of(FAILED);
            case COMPLETED, FAILED -> Set.of();                // son durumlar
        };
    }

    public boolean canMoveTo(SagaStatus target) {
        return next().contains(target);
    }
}