package com.gorkemuysal.outbox;

import com.gorkemuysal.outbox.outbox.OutboxCleaner;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = {
        "outbox.publisher.initial-delay-ms=3600000",   // publisher bekleyen satırı yayınlamasın
        "outbox.cleanup.batch-size=1000"
})
@DirtiesContext
class OutboxCleanupTest {

    @Autowired JdbcTemplate jdbc;
    @Autowired OutboxCleaner cleaner;

    @Test
    void deletesOnlyOldPublishedEvents() {
        // 2500 eski ve yayınlanmış olay (silinmeli)
        jdbc.update("""
                INSERT INTO outbox_events (aggregate_id, type, payload, created_at, published_at)
                SELECT g::text, 'UserRegistered', 'x', now() - interval '40 days', now() - interval '40 days'
                FROM generate_series(1, 2500) g""");
        // Dün yayınlanmış olay (saklama süresi dolmadı, kalmalı)
        jdbc.update("""
                INSERT INTO outbox_events (aggregate_id, type, payload, created_at, published_at)
                VALUES ('recent', 'UserRegistered', 'x', now() - interval '1 day', now() - interval '1 day')""");
        // Çok eski ama HİÇ yayınlanmamış olay (asla silinmemeli)
        jdbc.update("""
                INSERT INTO outbox_events (aggregate_id, type, payload, created_at)
                VALUES ('stuck', 'UserRegistered', 'x', now() - interval '40 days')""");

        int deleted = cleaner.cleanUp();

        assertThat(deleted).isEqualTo(2500);
        List<String> remaining = jdbc.queryForList("SELECT aggregate_id FROM outbox_events ORDER BY id", String.class);
        assertThat(remaining).containsExactly("recent", "stuck");
    }
}