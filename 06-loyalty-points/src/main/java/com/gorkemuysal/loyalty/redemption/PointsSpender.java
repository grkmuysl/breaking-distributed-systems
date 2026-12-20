package com.gorkemuysal.loyalty.redemption;

import com.gorkemuysal.loyalty.LoyaltyAccountRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

// Asıl iş: puanı düş ve yanıtı hazırla. İdempotency'den habersiz.
@Component
public class PointsSpender {

    private final LoyaltyAccountRepository accountRepository;
    private final long processingDelayMs;

    public PointsSpender(LoyaltyAccountRepository accountRepository,
                         @Value("${loyalty.redeem.processing-delay-ms:0}") long processingDelayMs) {
        this.accountRepository = accountRepository;
        this.processingDelayMs = processingDelayMs;
    }

    // Çağıranın transaction'ına katılır, yoksa kendi transaction'ını açar
    @Transactional(propagation = Propagation.REQUIRED)
    public StoredResponse spend(String userId, int points) {
        sleep(processingDelayMs);   // testte yavaş bir işlemi taklit eder (ör. başka servise çağrı)
        if (accountRepository.spend(userId, points) == 0) {
            return new StoredResponse(409, "{\"error\":\"insufficient points\"}");
        }
        int remaining = accountRepository.findById(userId).orElseThrow().getPoints();
        String body = "{\"redemptionId\":\"%s\",\"userId\":\"%s\",\"pointsSpent\":%d,\"remainingPoints\":%d}"
                .formatted(UUID.randomUUID(), userId, points, remaining);
        return new StoredResponse(201, body);
    }

    private static void sleep(long ms) {
        if (ms <= 0) return;
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}