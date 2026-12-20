package com.gorkemuysal.loyalty.ledger;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface PointsLedgerRepository extends JpaRepository<PointsLedgerEntry, Long> {

    // 1 = sipariş için ilk kayıt, 0 = bu siparişin puanı zaten verilmiş
    @Modifying
    @Query(value = """
            INSERT INTO points_ledger (order_id, user_id, points, created_at)
            VALUES (:orderId, :userId, :points, now())
            ON CONFLICT (order_id) DO NOTHING
            """, nativeQuery = true)
    int addEntry(String orderId, String userId, int points);

    @Query(value = "SELECT COALESCE(SUM(points), 0) FROM points_ledger WHERE user_id = :userId", nativeQuery = true)
    int balanceOf(String userId);
}