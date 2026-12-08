package com.gorkemuysal.ticket;

import com.gorkemuysal.ticket.service.SoldOutException;
import com.gorkemuysal.ticket.service.TicketService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.util.Map;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "logging.level.org.hibernate.SQL=info")
@Import(TestcontainersConfiguration.class)
public class OversellingTest {

    private static final int CAPACITY = 100;
    private static final int REQUESTS = 500;

    @Autowired Map<String, TicketService> services;
    @Autowired EventRepository eventRepository;
    @Autowired TicketRepository ticketRepository;

    private Long eventId;

    @BeforeEach
    void setUp() {
        ticketRepository.deleteAll();
        eventRepository.deleteAll();
        eventId = eventRepository.save(new Event("Concert", CAPACITY)).getId();
        services.values().forEach(TicketService::resetMetrics);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"naive" , "atomic" , "pessimistic" , "optimistic" , "serializable"})          // yeni yöntem eklendikçe buraya eklenecek
    void shouldNotSellMoreThanCapacity(String strategy) throws InterruptedException {
        TicketService service = services.get(strategy);

        AtomicInteger success = new AtomicInteger();
        AtomicInteger soldOut = new AtomicInteger();
        Queue<Throwable> unexpected = new ConcurrentLinkedQueue<>();

        CountDownLatch start = new CountDownLatch(1);         // herkes aynı anda başlasın
        CountDownLatch done  = new CountDownLatch(REQUESTS);  // herkesin bitmesini bekle

        long startedAt;
        boolean finished;
        try (ExecutorService executor = Executors.newFixedThreadPool(64)) {
            for (int i = 0; i < REQUESTS; i++) {
                executor.submit(() -> {
                    try {
                        start.await();                 // start.countDown() gelene kadar bekle
                        service.purchase(eventId);
                        success.incrementAndGet();
                    } catch (SoldOutException e) {
                        soldOut.incrementAndGet();     // beklenen durum
                    } catch (Throwable e) {
                        unexpected.add(e);             // yoksa executor exception'ı sessizce yutar
                    } finally {
                        done.countDown();              // finally: exception olsa da sayılsın, test asılı kalmasın
                    }
                });
            }
            startedAt = System.nanoTime();
            start.countDown();                                 // yarışı başlat
            finished = done.await(60, TimeUnit.SECONDS);       // sonsuza kadar bekleme
            if (!finished) executor.shutdownNow();             // yoksa close() da sonsuza kadar bekler
        }
        long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000;
        long tickets = ticketRepository.countByEventId(eventId);
        int remaining = eventRepository.findById(eventId).orElseThrow().getRemaining();

        System.out.printf("%-12s %5d ms | success=%d soldOut=%d unexpected=%d | tickets=%d remaining=%d | retries=%d%n",
                strategy, elapsedMs, success.get(), soldOut.get(), unexpected.size(), tickets, remaining, service.retries());
        unexpected.stream().limit(3).forEach(Throwable::printStackTrace);

        assertThat(finished).as("all requests finished in time").isTrue();
        assertThat(unexpected).as("unexpected exceptions").isEmpty();
        assertThat(tickets).as("tickets sold").isLessThanOrEqualTo(CAPACITY);
        assertThat(tickets).as("counter consistent with tickets").isEqualTo(CAPACITY - remaining);
        assertThat(success.get()).as("every success has a ticket").isEqualTo(tickets);
        assertThat(tickets).as("capacity fully sold").isEqualTo(CAPACITY);
    }
}

