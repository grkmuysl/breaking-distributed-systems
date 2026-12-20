package com.gorkemuysal.loyalty.redemption;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

public interface IdempotencyKeyRepository extends JpaRepository<IdempotencyKey, String> {

    // Key'i yanıtıyla birlikte kaydet; zaten varsa dokunma (kendi transaction'ında)
    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO idempotency_keys (idempotency_key, request_hash, response_status, response_body, created_at)
            VALUES (:key, :requestHash, :status, :body, now())
            ON CONFLICT (idempotency_key) DO NOTHING
            """, nativeQuery = true)
    int saveResponse(String key, String requestHash, int status, String body);

    // Key'i işlemden ÖNCE sahiplen. 1 = bu istek sahibi, 0 = başka bir istek zaten sahiplenmiş
    @Modifying
    @Query(value = """
            INSERT INTO idempotency_keys (idempotency_key, request_hash, created_at)
            VALUES (:key, :requestHash, now())
            ON CONFLICT (idempotency_key) DO NOTHING
            """, nativeQuery = true)
    int claim(String key, String requestHash);

    @Modifying
    @Query(value = """
            UPDATE idempotency_keys SET response_status = :status, response_body = :body
            WHERE idempotency_key = :key
            """, nativeQuery = true)
    void complete(String key, int status, String body);
}