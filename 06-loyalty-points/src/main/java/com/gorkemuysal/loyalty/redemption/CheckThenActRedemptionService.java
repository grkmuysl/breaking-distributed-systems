package com.gorkemuysal.loyalty.redemption;

import org.springframework.stereotype.Service;

// Naif idempotency: "yanıt kayıtlı mı?" diye bak, yoksa işle, sonra yanıtı kaydet.
// Üç adım, üç ayrı transaction: bir cache gibi.
@Service("check-then-act")
public class CheckThenActRedemptionService implements RedemptionService {

    private final IdempotencyKeyRepository keys;
    private final PointsSpender spender;

    public CheckThenActRedemptionService(IdempotencyKeyRepository keys, PointsSpender spender) {
        this.keys = keys;
        this.spender = spender;
    }

    @Override
    public StoredResponse redeem(String idempotencyKey, String userId, int points) {
        var existing = keys.findById(idempotencyKey);                           // 1. kontrol
        if (existing.isPresent()) {
            return existing.get().storedResponse();
        }
        StoredResponse response = spender.spend(userId, points);                // 2. işle
        keys.saveResponse(idempotencyKey, RedemptionService.requestHash(userId, points),
                response.status(), response.body());                            // 3. kaydet
        return response;
    }
}