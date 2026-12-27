package com.gorkemuysal.food.order;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

// Değişmez kuralların (docs/DESIGN.md, bölüm 5) order'ın kendi verisiyle kontrol edilebilenleri.
// Her sorgu kuralı BOZAN satırları döner: sağlıklı bir sistemde sonuç boştur.
@Component
public class ConsistencyAudit {

    private final JdbcClient jdbc;

    ConsistencyAudit(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // D1: süresi dolmuş halde bekleme durumunda sipariş kalmaz.
    // "grace": zaman aşımı işinin süresi dolan siparişi fark edip iptal etmesi için tanınan pay.
    // Süresi bundan daha kısa süre önce dolan sipariş "yolda" sayılır, bozuk değil.
    public List<UUID> d1OverdueWaitingOrders(Duration grace) {
        return jdbc.sql("""
                        select id from orders
                        where status in ('AWAITING_RESTAURANT', 'ACCEPTED')
                          and deadline < :cutoff
                        """)
                .param("cutoff", Timestamp.from(Instant.now().minus(grace)))
                .query(UUID.class)
                .list();
    }
}