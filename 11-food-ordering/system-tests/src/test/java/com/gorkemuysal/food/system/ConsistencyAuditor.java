package com.gorkemuysal.food.system;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

// Dış denetçi: docs/DESIGN.md'deki bütün değişmez kurallar (D1–D7). D4–D7 iki servisin verisini karşılaştırır.
// Servisler birbirinin veritabanına bakamaz; bu sınıf hiçbir servisin parçası değil, hepsini dışarıdan okur.
// Veritabanları ayrı olduğu için SQL join yok: her birinden durumları çeker, eşleştirmeyi burada yapar.
//
// Sistem "sonunda tutarlı": bir sipariş iptal edildiği anda blokesi henüz kaldırılmamış olabilir, bu bir hata değil.
// Bu yüzden tek bir denetimin sonucu değil, "sistem durulduğunda ihlal kalmıyor" iddiası anlamlıdır:
// testler denetimi ihlaller sıfırlanana kadar tekrarlar, belli bir sürede sıfırlanmazsa kural bozulmuştur.
final class ConsistencyAuditor {

    // Parası müşteriye dönmüş ya da hiç tutulmamış ödeme durumları
    private static final Set<String> MONEY_NOT_HELD = Set.of("RELEASED", "REFUNDED", "DECLINED");
    // Yemeği yolda ya da teslim edilmiş sipariş durumları
    private static final Set<String> FOOD_ON_ITS_WAY = Set.of("ACCEPTED", "COURIER_ASSIGNED", "DELIVERED");

    private ConsistencyAuditor() {
    }

    // Yalnızca verilen siparişleri denetler (diğer testlerin siparişleri karışmasın).
    // Sonuç: kural → kuralı bozan siparişler. Sağlıklı sistemde bütün listeler boş.
    static Map<String, List<UUID>> audit(Collection<UUID> orders) throws Exception {
        Map<UUID, String> orderStatus = statuses("order_db", "select id, status from orders");
        Map<UUID, String> paymentStatus = statuses("payment_db", "select order_id, status from payments");
        Set<UUID> carriedByCourier = statuses("courier_db",
                "select current_order_id, status from couriers where status = 'BUSY'").keySet();

        Set<UUID> overdueWaiting = statuses("order_db", """
                select id, status from orders
                where status in ('AWAITING_RESTAURANT', 'ACCEPTED') and deadline < now()""").keySet();
        Set<UUID> paidMoreThanOnce = statuses("payment_db", """
                select order_id, 'x' from payments group by order_id having count(*) > 1""").keySet();
        Set<UUID> carriedByMoreThanOne = statuses("courier_db", """
                select current_order_id, 'x' from couriers
                where status = 'BUSY' group by current_order_id having count(*) > 1""").keySet();

        Map<String, List<UUID>> violations = new LinkedHashMap<>();

        // D1–D3 tek servisin verisiyle kontrol edilebilir; servislerin kendi ConsistencyAudit'leri de aynı soruyu sorar.
        // Burada da varlar ki kaos testi bütün kuralları tek yerden, dışarıdan denetleyebilsin.
        // D1: süresi dolmuş halde bekleme durumunda sipariş kalmaz
        violations.put("D1", orders.stream().filter(overdueWaiting::contains).toList());
        // D2: bir sipariş için iki ödeme kaydı olmaz (bankadaki bloke sayısını testler ayrıca kontrol eder)
        violations.put("D2", orders.stream().filter(paidMoreThanOnce::contains).toList());
        // D3: bir siparişin birden fazla aktif kurye ataması olmaz
        violations.put("D3", orders.stream().filter(carriedByMoreThanOne::contains).toList());

        // D4: iptal edilmiş siparişin aktif kurye ataması olmaz
        violations.put("D4", orders.stream()
                .filter(o -> "CANCELLED".equals(orderStatus.get(o)) && carriedByCourier.contains(o))
                .toList());

        // D5: iptal edilmiş siparişin parası tutulmuş kalmaz.
        // Ödeme satırı hiç yoksa para hiç tutulmamıştır: ihlal değil.
        violations.put("D5", orders.stream()
                .filter(o -> "CANCELLED".equals(orderStatus.get(o))
                        && paymentStatus.containsKey(o)
                        && !MONEY_NOT_HELD.contains(paymentStatus.get(o)))
                .toList());

        // D6: teslim edilmiş siparişin parası tahsil edilmemiş olmaz
        violations.put("D6", orders.stream()
                .filter(o -> "DELIVERED".equals(orderStatus.get(o)) && !"CAPTURED".equals(paymentStatus.get(o)))
                .toList());

        // D7: parası tahsil edilmiş sipariş ne ilerliyor, ne teslim edilmiş, ne de iade edilmiş halde olmaz.
        // (İade edilmişse ödeme artık CAPTURED değil REFUNDED olur.)
        violations.put("D7", orders.stream()
                .filter(o -> "CAPTURED".equals(paymentStatus.get(o)) && !FOOD_ON_ITS_WAY.contains(orderStatus.get(o)))
                .toList());

        return violations;
    }

    // İlk sütun sipariş id'si, ikinci sütun durum
    private static Map<UUID, String> statuses(String database, String sql) throws Exception {
        Map<UUID, String> result = new HashMap<>();
        try (Connection db = FoodSystem.database(database);
             Statement query = db.createStatement();
             ResultSet rows = query.executeQuery(sql)) {
            while (rows.next()) {
                result.put(rows.getObject(1, UUID.class), rows.getString(2));
            }
        }
        return result;
    }
}