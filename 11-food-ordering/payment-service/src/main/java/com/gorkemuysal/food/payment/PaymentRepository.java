package com.gorkemuysal.food.payment;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface PaymentRepository extends JpaRepository<Payment, UUID> {

    List<Payment> findByOrderId(UUID orderId);

    // Şartlı geçiş: ödeme hâlâ "from" durumundaysa "to"ya geçir; dönen sayı etkilenen satır sayısı
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Payment p set p.status = :to where p.orderId = :orderId and p.status = :from")
    int transition(UUID orderId, PaymentStatus from, PaymentStatus to);

    // Zamanı gelmiş, verilen durumdaki ödemeler, en eskisi önce
    List<Payment> findTop50ByStatusAndNextAttemptAtBeforeOrderByNextAttemptAtAsc(PaymentStatus status, Instant now);


    // Son tarihi geçmiş ödemeler: verilen andan önce oluşturulmuş ve hâlâ verilen durumda olanlar
    List<Payment> findTop50ByStatusAndCreatedAtBeforeOrderByCreatedAtAsc(PaymentStatus status, Instant before);

    // Bir sonraki denemeyi planla. Ödeme bu arada başka bir duruma geçtiyse dokunma.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Payment p set p.attempts = p.attempts + 1, p.nextAttemptAt = :next
            where p.orderId = :orderId and p.status = :status""")
    int scheduleNextAttempt(UUID orderId, PaymentStatus status, Instant next);

    // Blokeyi kaldırma işini başlat: durum RELEASING olur, ilk deneme hemen yapılır.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Payment p set p.status = com.gorkemuysal.food.payment.PaymentStatus.RELEASING,
                                 p.attempts = 0, p.nextAttemptAt = :now
            where p.orderId = :orderId and p.status = :from""")
    int startRelease(UUID orderId, PaymentStatus from, Instant now);

    // Tahsilat işini başlat: durum CAPTURING olur, ilk deneme hemen yapılır.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update Payment p set p.status = com.gorkemuysal.food.payment.PaymentStatus.CAPTURING,
                                 p.attempts = 0, p.nextAttemptAt = :now
            where p.orderId = :orderId and p.status = :from""")
    int startCapture(UUID orderId, PaymentStatus from, Instant now);
}