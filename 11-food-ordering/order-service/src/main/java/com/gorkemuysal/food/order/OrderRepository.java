package com.gorkemuysal.food.order;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface OrderRepository extends JpaRepository<Order, UUID> {

    // Şartlı durum geçişi: sipariş hâlâ "from" durumundaysa "to"ya geçir.
    // Dönen sayı 1 ise geçiş bizim, 0 ise sipariş başka bir duruma geçmiş demektir.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Order o set o.status = :to where o.id = :id and o.status = :from")
    int transition(UUID id, OrderStatus from, OrderStatus to);

    // Restoran beklemesine geç ve son tarihi aynı cümlede yaz
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Order o set o.status = com.gorkemuysal.food.order.OrderStatus.AWAITING_RESTAURANT,
                               o.deadline = :deadline
            where o.id = :id and o.status = com.gorkemuysal.food.order.OrderStatus.PAYMENT_PENDING""")
    int startWaitingForRestaurant(UUID id, Instant deadline);

    // Restoran kabul etti: yemek hazırlanırken kurye aranıyor, kurye için son tarih yazılır
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Order o set o.status = com.gorkemuysal.food.order.OrderStatus.ACCEPTED,
                               o.deadline = :deadline
            where o.id = :id and o.status = com.gorkemuysal.food.order.OrderStatus.AWAITING_RESTAURANT""")
    int startWaitingForCourier(UUID id, Instant deadline);

    // Bu müşterinin bu anahtarla daha önce verdiği sipariş
    Optional<Order> findByCustomerIdAndIdempotencyKey(String customerId, String idempotencyKey);

    // Son tarihi geçmiş, hâlâ verilen durumda bekleyen siparişler
    List<Order> findTop50ByStatusAndDeadlineBefore(OrderStatus status, Instant now);
}