package com.gorkemuysal.transfer;

import com.gorkemuysal.transfer.service.InsufficientFundsException;
import com.gorkemuysal.transfer.service.TransferService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.math.BigDecimal;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "logging.level.org.hibernate.SQL=info")
@Import(TestcontainersConfiguration.class)
class LedgerTest {

    private static final BigDecimal AMOUNT = new BigDecimal("10.00");

    @Autowired @Qualifier("ledger") TransferService ledger;   // tek implementasyon, bean adıyla seçiyoruz
    @Autowired AccountRepository accountRepository;
    @Autowired LedgerEntryRepository ledgerEntryRepository;

    private Long bank;
    private Long a;
    private Long b;

    @BeforeEach
    void setUp() {
        ledgerEntryRepository.deleteAll();
        accountRepository.deleteAll();
        // balance kolonu bu serviste kullanılmıyor, 0 veriyoruz
        bank = accountRepository.save(new Account("BANK", BigDecimal.ZERO)).getId();
        a = accountRepository.save(new Account("A", BigDecimal.ZERO)).getId();
        b = accountRepository.save(new Account("B", BigDecimal.ZERO)).getId();
    }

    /** Açılış: parayı BANK'tan hesaba aktaran bir çift kayıt (toplam yine 0). */
    private void open(Long accountId, String amount) {
        UUID transferId = UUID.randomUUID();
        BigDecimal value = new BigDecimal(amount);
        ledgerEntryRepository.save(new LedgerEntry(transferId, bank, value.negate()));
        ledgerEntryRepository.save(new LedgerEntry(transferId, accountId, value));
    }

    @Test
    void oppositeTransfersKeepLedgerBalanced() throws InterruptedException {
        open(a, "10000.00");
        open(b, "10000.00");

        Result r = runConcurrently(100, i -> {
            if (i % 2 == 0) ledger.transfer(a, b, AMOUNT);
            else            ledger.transfer(b, a, AMOUNT);
        });
        r.print("opposite");

        assertThat(r.finished).isTrue();
        assertThat(r.unexpected).as("unexpected exceptions").isEmpty();
        assertThat(r.success.get()).isEqualTo(100);
        assertReconciled(2 + 100);  // 2 açılış + 100 transfer
        assertThat(ledgerEntryRepository.balanceOf(a).add(ledgerEntryRepository.balanceOf(b)))
                .isEqualByComparingTo("20000.00");
    }

    @Test
    void concurrentWithdrawalsShouldNotOverdraw() throws InterruptedException {
        open(a, "100.00");                    // A'da sadece 10 transferlik para var

        Result r = runConcurrently(50, i -> ledger.transfer(a, b, AMOUNT));
        r.print("overdraw");

        assertThat(r.finished).isTrue();
        assertThat(r.unexpected).as("unexpected exceptions").isEmpty();
        assertThat(ledgerEntryRepository.negativeAccounts(bank)).as("negative accounts").isEmpty();
        assertThat(r.success.get()).as("successful transfers").isEqualTo(10);
        assertThat(r.insufficient.get()).as("insufficient funds").isEqualTo(40);
        assertThat(ledgerEntryRepository.balanceOf(a)).isEqualByComparingTo("0.00");
        assertReconciled(1 + 10);   // 1 açılış + 10 başarılı transfer
    }

    /** Mutabakat: defter kendi içinde tutarlı mı? */
    private void assertReconciled(int expectedTransfers) {
        assertThat(ledgerEntryRepository.totalOfAllEntries()).as("sum of all entries").isEqualByComparingTo("0");
        assertThat(ledgerEntryRepository.unbalancedTransfers()).as("unbalanced transfers").isEmpty();
        // Kayıt sayısı: "hiç yazılmadı" durumunu yakalar (boş defterin toplamı da 0'dır)
        assertThat(ledgerEntryRepository.count()).as("entry count").isEqualTo(2L * expectedTransfers);
    }

    interface Task { void run(int i); }

    static final class Result {
        final AtomicInteger success = new AtomicInteger();
        final AtomicInteger insufficient = new AtomicInteger();
        final Queue<Throwable> unexpected = new ConcurrentLinkedQueue<>();
        boolean finished;
        long elapsedMs;

        void print(String name) {
            System.out.printf("%-9s %5d ms | success=%d insufficient=%d unexpected=%d%n",
                    name, elapsedMs, success.get(), insufficient.get(), unexpected.size());
            unexpected.stream().limit(3).forEach(Throwable::printStackTrace);
        }
    }

    private Result runConcurrently(int count, Task task) throws InterruptedException {
        Result r = new Result();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(count);

        long startedAt;
        try (ExecutorService executor = Executors.newFixedThreadPool(10)) {
            for (int i = 0; i < count; i++) {
                int index = i;                       // lambda'ya döngü değişkeni değil, kopyası verilir
                executor.submit(() -> {
                    try {
                        start.await();
                        task.run(index);
                        r.success.incrementAndGet();
                    } catch (InsufficientFundsException e) {
                        r.insufficient.incrementAndGet();
                    } catch (Throwable e) {
                        r.unexpected.add(e);
                    } finally {
                        done.countDown();
                    }
                });
            }
            startedAt = System.nanoTime();
            start.countDown();
            r.finished = done.await(60, TimeUnit.SECONDS);
            if (!r.finished) executor.shutdownNow();
        }
        r.elapsedMs = (System.nanoTime() - startedAt) / 1_000_000;
        return r;
    }
}