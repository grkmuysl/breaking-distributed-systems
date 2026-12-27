package com.gorkemuysal.food.courier;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

// Değişmez kuralların (docs/DESIGN.md, bölüm 5) courier'ın kendi verisiyle kontrol edilebilenleri.
// Her sorgu kuralı BOZAN satırları döner: sağlıklı bir sistemde sonuç boştur.
@Component
public class ConsistencyAudit {

    private final JdbcClient jdbc;

    ConsistencyAudit(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // D3: bir siparişin birden fazla aktif kurye ataması olmaz.
    // Teslimat kaydı sipariş başına tektir (orderId benzersiz). Aktif atamanın izi kurye tarafında:
    // aynı siparişi taşıyan birden fazla meşgul kurye varsa kural bozulmuştur.
    // "Yolda" payı yok: atama ve kuryeyi kapma aynı işlemde yapılır, ara durum hiç görünmez.
    public List<UUID> d3OrdersWithMoreThanOneBusyCourier() {
        return jdbc.sql("""
                        select current_order_id from couriers
                        where status = 'BUSY'
                        group by current_order_id
                        having count(*) > 1
                        """)
                .query(UUID.class)
                .list();
    }
}