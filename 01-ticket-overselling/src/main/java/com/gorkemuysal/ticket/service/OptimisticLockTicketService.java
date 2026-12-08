package com.gorkemuysal.ticket.service;

import com.gorkemuysal.ticket.Event;
import com.gorkemuysal.ticket.EventRepository;
import com.gorkemuysal.ticket.Ticket;
import com.gorkemuysal.ticket.TicketRepository;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

@Service("optimistic")
public class OptimisticLockTicketService implements TicketService{

    private final EventRepository eventRepository;
    private final TicketRepository ticketRepository;
    private final TransactionTemplate transactionTemplate;

    private static final int MAX_ATTEMPTS = 50;
    private final AtomicLong retries = new AtomicLong();

    OptimisticLockTicketService(EventRepository eventRepository, TicketRepository ticketRepository, TransactionTemplate transactionTemplate) {
        this.eventRepository = eventRepository;
        this.ticketRepository = ticketRepository;
        this.transactionTemplate = transactionTemplate;
    }

    @Override
    public void purchase(Long eventId) {
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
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
            } catch (ObjectOptimisticLockingFailureException e) {
                retries.incrementAndGet();

                try {
                    Thread.sleep(ThreadLocalRandom.current().nextInt(1, 10));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while retrying", ie);
                }
            }
        }
        throw new IllegalStateException("Retry limit exceeded");
    }

    @Override
    public long retries() { return retries.get(); }

    @Override
    public void resetMetrics() { retries.set(0); }
}
