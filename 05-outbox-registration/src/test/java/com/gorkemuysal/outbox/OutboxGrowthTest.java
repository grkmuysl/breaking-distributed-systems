package com.gorkemuysal.outbox;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;

// Deney: outbox tablosu büyüdükçe publisher'ın sorgusu ne kadar yavaşlıyor?
@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.initial-delay-ms=3600000")
@DirtiesContext
class OutboxGrowthTest {

    @Autowired JdbcTemplate jdbc;

    static final String PUBLISHER_QUERY = """
            SELECT * FROM outbox_events WHERE published_at IS NULL
            ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED""";

    @Test
    void publisherQueryOnGrowingTable() {
        // 1 milyon eski, yayınlanmış olay + 1 bekleyen olay
        jdbc.update("""
                INSERT INTO outbox_events (aggregate_id, type, payload, created_at, published_at)
                SELECT g::text, 'UserRegistered', g || ',user' || g || '@example.com',
                       now() - interval '30 days', now() - interval '30 days'
                FROM generate_series(1, 1000000) g""");
        jdbc.update("""
                INSERT INTO outbox_events (aggregate_id, type, payload, created_at)
                VALUES ('new', 'UserRegistered', 'new,new@example.com', now())""");
        jdbc.execute("ANALYZE outbox_events");
        explain("1M published + 1 pending");

        int deleted = jdbc.update("DELETE FROM outbox_events WHERE published_at IS NOT NULL");
        System.out.println("deleted " + deleted);
        explain("after DELETE (no vacuum)");

        jdbc.execute("VACUUM ANALYZE outbox_events");
        explain("after VACUUM");
    }

    void explain(String label) {
        System.out.println("=== " + label);
        jdbc.queryForList("EXPLAIN (ANALYZE, BUFFERS) " + PUBLISHER_QUERY, String.class).stream()
                .filter(line -> line.contains("Scan") || line.contains("Buffers: shared") || line.contains("Execution Time"))
                .forEach(line -> System.out.println("   " + line.trim()));
    }
}