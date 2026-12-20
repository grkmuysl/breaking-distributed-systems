package com.gorkemuysal.loyalty.redemption;

public interface RedemptionService {

    StoredResponse redeem(String idempotencyKey, String userId, int points);

    static String requestHash(String userId, int points) {
        return userId + ":" + points;
    }
}