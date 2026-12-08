package com.gorkemuysal.ticket.service;

import com.gorkemuysal.ticket.Event;
import com.gorkemuysal.ticket.EventRepository;
import com.gorkemuysal.ticket.Ticket;
import com.gorkemuysal.ticket.TicketRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

@Service("serializable")
public class SerializableTicketService implements TicketService {

    private static final int MAX_ATTEMPTS = 50;

    private final EventRepository eventRepository;
    private final TicketRepository ticketRepository;
    private final TransactionTemplate transactionTemplate;
    private final AtomicLong retries = new AtomicLong();

    SerializableTicketService(EventRepository eventRepository,
                              TicketRepository ticketRepository,
                              PlatformTransactionManager transactionManager) {
        this.eventRepository = eventRepository;
        this.ticketRepository = ticketRepository;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.transactionTemplate.setIsolationLevel(TransactionDefinition.ISOLATION_SERIALIZABLE);
    }

    @Override
    public void purchase(Long eventId) {
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                // Her deneme yeni bir SERIALIZABLE transaction
                transactionTemplate.executeWithoutResult(status -> {
                    Event event = eventRepository.findById(eventId)
                            .orElseThrow(() -> new EventNotFoundException(eventId));

                    if (event.getRemaining() <= 0) {
                        throw new SoldOutException(eventId);
                    }

                    event.decrementRemaining();
                    ticketRepository.save(new Ticket(eventId));
                });
                return;
            } catch (RuntimeException e) {
                if (!isSerializationFailure(e)) {
                    throw e;
                }
                retries.incrementAndGet();
                sleepRandomly();
            }
        }
        throw new IllegalStateException("Retry limit exceeded");
    }

    /**
     * Postgres serialization failure'ı SQLState 40001 ile bildirir. Hata Hibernate ve Spring
     * katmanlarında farklı sınıflara sarılabildiği için sınıfa değil, zincirdeki koda bakıyoruz.
     */
    private static boolean isSerializationFailure(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof SQLException sql && "40001".equals(sql.getSQLState())) {
                return true;
            }
        }
        return false;
    }

    private static void sleepRandomly() {
        try {
            Thread.sleep(ThreadLocalRandom.current().nextInt(1, 10));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while retrying", ie);
        }
    }

    @Override
    public long retries() { return retries.get(); }

    @Override
    public void resetMetrics() { retries.set(0); }
}
