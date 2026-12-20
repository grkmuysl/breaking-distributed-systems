package com.gorkemuysal.loyalty.redemption;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "idempotency_keys")
public class IdempotencyKey {

    @Id
    private String idempotencyKey;

    @Column(nullable = false)
    private String requestHash;        // aynı key + farklı istek gövdesi = istemci hatası

    private Integer responseStatus;    // null = işlem henüz bitmedi

    @Column(columnDefinition = "text")
    private String responseBody;

    private Instant createdAt;

    protected IdempotencyKey() {
    }

    public String getRequestHash() { return requestHash; }

    public StoredResponse storedResponse() {
        return responseStatus == null ? null : new StoredResponse(responseStatus, responseBody);
    }
}