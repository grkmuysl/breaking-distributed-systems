package com.gorkemuysal.loyalty;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface LoyaltyAccountRepository extends JpaRepository<LoyaltyAccount, String> {

    // Hesap yoksa oluştur, varsa puanı artır (tek atomik SQL, P1'deki gibi)
    @Modifying
    @Query(value = """
            INSERT INTO loyalty_accounts (user_id, points) VALUES (:userId, :points)
            ON CONFLICT (user_id) DO UPDATE SET points = loyalty_accounts.points + :points
            """, nativeQuery = true)
    void addPoints(String userId, int points);

    // Yeterli puan varsa düş (atomik). 1 = harcandı, 0 = yetersiz puan / hesap yok
    @Modifying
    @Query(value = """
        UPDATE loyalty_accounts SET points = points - :points
        WHERE user_id = :userId AND points >= :points
        """, nativeQuery = true)
    int spend(String userId, int points);
}