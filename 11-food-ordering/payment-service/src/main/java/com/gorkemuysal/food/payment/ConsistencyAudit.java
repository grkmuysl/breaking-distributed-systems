package com.gorkemuysal.food.payment;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

// Değişmez kuralların (docs/DESIGN.md, bölüm 5) payment'ın kendi verisiyle kontrol edilebilenleri.
// Her sorgu kuralı BOZAN satırları döner: sağlıklı bir sistemde sonuç boştur.
@Component
public class ConsistencyAudit {

    private final JdbcClient jdbc;

    ConsistencyAudit(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // D2: bir sipariş için para iki kez tahsil edilmez, iki kez iade edilmez.
    // Bir siparişin ödemesi tek satırlık bir durum makinesidir; tahsilat ve iade o satırın durumlarıdır.
    // İki kez tahsilat ya da iade ancak aynı sipariş için İKİ ödeme satırı varsa olabilir.
    // Burada "yolda" diye bir pay yok: kopya satır hiçbir zaman kendiliğinden düzelmez.
    public List<UUID> d2OrdersWithMoreThanOnePayment() {
        return jdbc.sql("""
                        select order_id from payments
                        group by order_id
                        having count(*) > 1
                        """)
                .query(UUID.class)
                .list();
    }
}