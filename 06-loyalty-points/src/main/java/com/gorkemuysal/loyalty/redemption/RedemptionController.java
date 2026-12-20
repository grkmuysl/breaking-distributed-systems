package com.gorkemuysal.loyalty.redemption;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
public class RedemptionController {

    private final RedemptionService redemptionService;

    // Hangi strateji? loyalty.idempotency=check-then-act | claim-first
    public RedemptionController(Map<String, RedemptionService> services,
                                @Value("${loyalty.idempotency:claim-first}") String mode) {
        this.redemptionService = services.get(mode);
        if (redemptionService == null) {
            throw new IllegalArgumentException("Unknown loyalty.idempotency: " + mode + ", expected one of " + services.keySet());
        }
    }

    @PostMapping("/users/{userId}/redemptions")
    ResponseEntity<String> redeem(@PathVariable String userId,
                                  @RequestHeader("Idempotency-Key") String idempotencyKey,
                                  @RequestBody RedeemRequest request) {
        StoredResponse response = redemptionService.redeem(idempotencyKey, userId, request.points());
        return ResponseEntity.status(response.status())
                .contentType(MediaType.APPLICATION_JSON)
                .body(response.body());
    }
}