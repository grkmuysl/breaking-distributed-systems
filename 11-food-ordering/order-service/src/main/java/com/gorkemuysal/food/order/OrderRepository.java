package com.gorkemuysal.food.order;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.util.UUID;

public interface OrderRepository extends JpaRepository<Order, UUID> {

    // Şartlı durum geçişi: sipariş hâlâ "from" durumundaysa "to"ya geçir.
    // Dönen sayı 1 ise geçiş bizim, 0 ise sipariş başka bir duruma geçmiş demektir.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Order o set o.status = :to where o.id = :id and o.status = :from")
    int transition(UUID id, OrderStatus from, OrderStatus to);
}