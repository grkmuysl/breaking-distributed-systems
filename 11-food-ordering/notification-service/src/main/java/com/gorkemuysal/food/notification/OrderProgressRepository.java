package com.gorkemuysal.food.notification;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface OrderProgressRepository extends JpaRepository<OrderProgress, String> {

    // Aşamayı yalnızca İLERİ taşı: kayıt yoksa ekle, varsa büyük olanı tut. Geri gitmek mümkün değil.
    @Modifying
    @Query(value = """
            insert into order_progress (order_id, stage, updated_at) values (:orderId, :stage, now())
            on conflict (order_id) do update
                set stage = greatest(order_progress.stage, excluded.stage), updated_at = now()""",
            nativeQuery = true)
    void advance(String orderId, int stage);
}