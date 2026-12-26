package com.gorkemuysal.food.courier;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface DeliveryRepository extends JpaRepository<Delivery, UUID> {

    List<Delivery> findByOrderId(UUID orderId);

    // Kurye bekleyen teslimatlar, en uzun süredir bekleyen önce
    List<Delivery> findTop50ByStatusOrderByCreatedAtAsc(DeliveryStatus status);

    // SELECT ... FOR UPDATE: satırı işlem bitene kadar kilitler. Aynı sipariş için ikinci bir atama
    // denemesi burada bekler; sırası gelince satırı güncel haliyle (artık ASSIGNED) görür.
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select d from Delivery d where d.orderId = :orderId")
    Optional<Delivery> lockByOrderId(UUID orderId);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Delivery d set d.status = com.gorkemuysal.food.courier.DeliveryStatus.ASSIGNED,
                                  d.courierId = :courierId
            where d.orderId = :orderId and d.status = com.gorkemuysal.food.courier.DeliveryStatus.SEARCHING""")
    int assign(UUID orderId, UUID courierId);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Delivery d set d.status = com.gorkemuysal.food.courier.DeliveryStatus.CANCELLED
            where d.orderId = :orderId""")
    int cancel(UUID orderId);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Delivery d set d.status = com.gorkemuysal.food.courier.DeliveryStatus.DELIVERED
            where d.orderId = :orderId""")
    int complete(UUID orderId);
}