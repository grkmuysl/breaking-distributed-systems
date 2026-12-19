package com.gorkemuysal.outbox.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

// Yayınlanmış ve saklama süresi dolmuş outbox satırlarını küçük parçalar halinde siler
@Component
public class OutboxCleaner {

    private static final Logger log = LoggerFactory.getLogger(OutboxCleaner.class);

    private final OutboxEventRepository outboxEventRepository;
    private final Duration retention;
    private final int batchSize;

    public OutboxCleaner(OutboxEventRepository outboxEventRepository,
                         @Value("${outbox.cleanup.retention:7d}") Duration retention,
                         @Value("${outbox.cleanup.batch-size:1000}") int batchSize) {
        this.outboxEventRepository = outboxEventRepository;
        this.retention = retention;
        this.batchSize = batchSize;
    }

    @Scheduled(cron = "${outbox.cleanup.cron:0 0 * * * *}")   // varsayılan: her saat başı
    public int cleanUp() {
        Instant cutoff = Instant.now().minus(retention);
        int total = 0;
        int deleted;
        do {
            deleted = outboxEventRepository.deletePublishedBefore(cutoff, batchSize);
            total += deleted;
        } while (deleted == batchSize);   // son parça eksik geldiyse silinecek satır kalmadı
        log.info("Outbox cleanup: deleted {} published events older than {}", total, cutoff);
        return total;
    }
}