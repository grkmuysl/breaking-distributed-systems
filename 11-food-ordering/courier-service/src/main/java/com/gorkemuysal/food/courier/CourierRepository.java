package com.gorkemuysal.food.courier;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface CourierRepository extends JpaRepository<Courier, UUID> {

    // Boştaki kuryeler, en uzun süredir bekleyen önce
    List<Courier> findTop10ByStatusOrderByAvailableSinceAsc(CourierStatus status);

    // Kuryeyi kap: yalnızca hâlâ boştaysa. Aynı anda iki sipariş aynı kuryeyi kapmaya çalışırsa
    // biri 1 satır, diğeri 0 satır görür.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Courier c set c.status = com.gorkemuysal.food.courier.CourierStatus.BUSY,
                                 c.currentOrderId = :orderId
            where c.id = :courierId and c.status = com.gorkemuysal.food.courier.CourierStatus.AVAILABLE""")
    int claim(UUID courierId, UUID orderId);

    // Kuryeyi boşa çıkar: yalnızca hâlâ bu siparişi taşıyorsa. Sıranın sonuna geçer.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Courier c set c.status = com.gorkemuysal.food.courier.CourierStatus.AVAILABLE,
                                 c.currentOrderId = null, c.availableSince = :now
            where c.id = :courierId and c.currentOrderId = :orderId""")
    int release(UUID courierId, UUID orderId, Instant now);
}