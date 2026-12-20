package com.gorkemuysal.loyalty.redemption;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

// Önce key'i sahiplen, sonra işle; hepsi tek transaction'da.
// Aynı key ile gelen ikinci istek INSERT'te birincinin commit'ini bekler, sonra kayıtlı yanıtı döner.
@Service("claim-first")
public class ClaimFirstRedemptionService implements RedemptionService {

    private final IdempotencyKeyRepository keys;
    private final PointsSpender spender;

    public ClaimFirstRedemptionService(IdempotencyKeyRepository keys, PointsSpender spender) {
        this.keys = keys;
        this.spender = spender;
    }

    @Override
    @Transactional
    public StoredResponse redeem(String idempotencyKey, String userId, int points) {
        String requestHash = RedemptionService.requestHash(userId, points);

        if (keys.claim(idempotencyKey, requestHash) == 0) {
            // Key başkasının: birincisi commit olana kadar INSERT bekledi, kayıt artık görünür
            IdempotencyKey existing = keys.findById(idempotencyKey).orElseThrow();
            if (!existing.getRequestHash().equals(requestHash)) {
                return new StoredResponse(422, "{\"error\":\"idempotency key reused with a different request\"}");
            }
            return existing.storedResponse();
        }

        StoredResponse response = spender.spend(userId, points);   // aynı transaction'a katılır
        keys.complete(idempotencyKey, response.status(), response.body());
        return response;
    }
}