package com.gorkemuysal.transfer;

import com.gorkemuysal.transfer.service.TransferService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "logging.level.org.hibernate.SQL=info")
@Import(TestcontainersConfiguration.class)
class DeadlockTest {

    private static final int TRANSFERS = 100;
    private static final BigDecimal INITIAL = new BigDecimal("10000.00");
    private static final BigDecimal AMOUNT = new BigDecimal("10.00");

    @Autowired Map<String, TransferService> services;
    @Autowired AccountRepository accountRepository;

    private Long a;
    private Long b;

    @BeforeEach
    void setUp() {
        accountRepository.deleteAll();
        a = accountRepository.save(new Account("A", INITIAL)).getId();
        b = accountRepository.save(new Account("B", INITIAL)).getId();
    }


    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"naive" , "ordered"})
    void oppositeTransfersShouldNotDeadlock(String strategy) throws InterruptedException {
        TransferService service = services.get(strategy);

        AtomicInteger success = new AtomicInteger();
        AtomicInteger deadlocks = new AtomicInteger();
        Queue<Throwable> unexpected = new ConcurrentLinkedQueue<>();

        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(TRANSFERS);

        long startedAt;
        boolean finished;
        try (ExecutorService executor = Executors.newFixedThreadPool(10)) {
            for (int i = 0; i < TRANSFERS; i++) {
                boolean aToB = i % 2 == 0;                 // yarısı A→B, yarısı B→A
                executor.submit(() -> {
                    try {
                        start.await();
                        if (aToB) service.transfer(a, b, AMOUNT);
                        else      service.transfer(b, a, AMOUNT);
                        success.incrementAndGet();
                    } catch (Throwable e) {
                        if (isDeadlock(e)) deadlocks.incrementAndGet();
                        else unexpected.add(e);
                    } finally {
                        done.countDown();
                    }
                });
            }
            startedAt = System.nanoTime();
            start.countDown();
            finished = done.await(120, TimeUnit.SECONDS);
            if (!finished) executor.shutdownNow();
        }
        long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000;

        BigDecimal balanceA = accountRepository.findById(a).orElseThrow().getBalance();
        BigDecimal balanceB = accountRepository.findById(b).orElseThrow().getBalance();
        BigDecimal total = balanceA.add(balanceB);

        System.out.printf("%-8s %6d ms | success=%d deadlocks=%d unexpected=%d | A=%s B=%s total=%s%n",
                strategy, elapsedMs, success.get(), deadlocks.get(), unexpected.size(), balanceA, balanceB, total);
        unexpected.stream().limit(3).forEach(Throwable::printStackTrace);

        assertThat(finished).as("all transfers finished in time").isTrue();
        assertThat(unexpected).as("unexpected exceptions").isEmpty();
        assertThat(total).as("total money").isEqualByComparingTo(INITIAL.add(INITIAL));
        assertThat(deadlocks.get()).as("deadlocks").isZero();
        assertThat(success.get()).as("successful transfers").isEqualTo(TRANSFERS);
    }

    /** Postgres deadlock kodu: 40P01 (P1'deki 40001'in kardeşi) */
    private static boolean isDeadlock(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof SQLException sql && "40P01".equals(sql.getSQLState())) return true;
        }
        return false;
    }
}