package com.gorkemuysal.food.system;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Denetçinin kendisini test ediyoruz: hatayı gerçekten görüyor mu?
// Sağlıklı siparişler oluşturur, sonra servisleri atlayıp veritabanlarını doğrudan bozarak
// "kodda bir hata olsaydı" durumlarını taklit eder. Denetçi her bozukluğu doğru kurala bağlamalı.
class AuditIT {

    @BeforeAll
    static void startSystem() {
        FoodSystem.start();
    }

    @Test
    void auditorReportsEachBrokenRule_andNothingForHealthyOrders() throws Exception {
        String customer = "denetim-" + UUID.randomUUID();
        FoodSystem.BANK.approve(customer);
        UUID item = Orders.addMenuItem("audit-place");
        List<UUID> orders = List.of(
                Orders.place(customer, "audit-place", item),
                Orders.place(customer, "audit-place", item),
                Orders.place(customer, "audit-place", item),
                Orders.place(customer, "audit-place", item),
                Orders.place(customer, "audit-place", item));

        // Hepsi para bloke edilmiş, restoranı bekliyor: tutarlı bir ara durum. Denetçi hiçbir şey bulmamalı.
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            for (UUID order : orders) {
                assertThat(orderStatus(order)).isEqualTo("AWAITING_RESTAURANT");
            }
        });
        assertThat(ConsistencyAuditor.audit(orders)).allSatisfy((rule, broken) -> assertThat(broken).isEmpty());
        UUID cancelledButHeld = orders.get(0);
        UUID deliveredNotCaptured = orders.get(1);
        UUID capturedButStuck = orders.get(2);
        UUID cancelledButCarried = orders.get(3);
        UUID healthy = orders.get(4);

        // Kodda hata varmış gibi: order iptal etti ama payment'a haber vermedi
        sql("order_db", "update orders set status = 'CANCELLED' where id = ?", cancelledButHeld);
        // Teslim edildi ama tahsilat hiç yapılmadı
        sql("order_db", "update orders set status = 'DELIVERED' where id = ?", deliveredNotCaptured);
        // Para çekildi ama sipariş restoranı beklemeye devam ediyor
        sql("payment_db", "update payments set status = 'CAPTURED' where order_id = ?", capturedButStuck);
        // İptal edildi, para doğru biçimde serbest; ama bir kurye hâlâ bu siparişi taşıyor
        sql("order_db", "update orders set status = 'CANCELLED' where id = ?", cancelledButCarried);
        sql("payment_db", "update payments set status = 'RELEASED' where order_id = ?", cancelledButCarried);
        sql("courier_db", """
                insert into couriers (id, name, status, current_order_id, available_since)
                values (gen_random_uuid(), 'hayalet', 'BUSY', ?, now())""", cancelledButCarried);

        Map<String, List<UUID>> violations = ConsistencyAuditor.audit(orders);

        assertThat(violations).containsExactly(
                Map.entry("D1", List.of()),
                Map.entry("D2", List.of()),
                Map.entry("D3", List.of()),
                Map.entry("D4", List.of(cancelledButCarried)),
                Map.entry("D5", List.of(cancelledButHeld)),
                Map.entry("D6", List.of(deliveredNotCaptured)),
                Map.entry("D7", List.of(capturedButStuck)));
        assertThat(violations.values()).noneMatch(list -> list.contains(healthy));
    }

    private static String orderStatus(UUID order) throws Exception {
        try (Connection db = FoodSystem.database("order_db");
             PreparedStatement query = db.prepareStatement("select status from orders where id = ?")) {
            query.setObject(1, order);
            try (ResultSet row = query.executeQuery()) {
                return row.next() ? row.getString(1) : null;
            }
        }
    }

    private static void sql(String database, String sql, UUID id) throws Exception {
        try (Connection db = FoodSystem.database(database);
             PreparedStatement statement = db.prepareStatement(sql)) {
            statement.setObject(1, id);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
    }
}