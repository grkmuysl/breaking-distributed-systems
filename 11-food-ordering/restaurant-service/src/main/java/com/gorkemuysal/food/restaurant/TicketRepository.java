package com.gorkemuysal.food.restaurant;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TicketRepository extends JpaRepository<Ticket, UUID> {

    List<Ticket> findByOrderId(UUID orderId);

    Optional<Ticket> findOneByOrderId(UUID orderId);

    // Şartlı geçiş: fiş hâlâ "from" durumundaysa "to"ya geçir; dönen sayı etkilenen satır sayısı
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Ticket t set t.status = :to where t.orderId = :orderId and t.status = :from")
    int transition(UUID orderId, TicketStatus from, TicketStatus to);

    // Order'ın iptal kararı: bekleyen ya da kabul edilmiş fiş iptal olur. Reddedilmiş fiş zaten hazırlanmıyor.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Ticket t set t.status = com.gorkemuysal.food.restaurant.TicketStatus.CANCELLED
            where t.orderId = :orderId
              and t.status in (com.gorkemuysal.food.restaurant.TicketStatus.WAITING,
                               com.gorkemuysal.food.restaurant.TicketStatus.ACCEPTED)""")
    int cancel(UUID orderId);
}